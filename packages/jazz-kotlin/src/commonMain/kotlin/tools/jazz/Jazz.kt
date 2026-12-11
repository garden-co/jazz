package tools.jazz

import kotlin.concurrent.Volatile
import kotlin.concurrent.atomics.AtomicBoolean
import kotlin.concurrent.atomics.AtomicReference
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.withContext
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long

/**
 * What [start] returns on [dispatcher], for a handle someone must give back:
 * withContext drops its result when the caller was cancelled meanwhile, so
 * [giveBack] gets the handle then.
 */
internal suspend fun <T : Any> startHandle(dispatcher: CoroutineDispatcher, giveBack: (T) -> Unit, start: () -> T): T {
    var started: T? = null
    try {
        return withContext(dispatcher) { start().also { started = it } }
    } catch (e: Throwable) {
        started?.let { handle -> withContext(dispatcher + NonCancellable) { runCatching { giveBack(handle) } } }
        throw e
    }
}

/** The JSON settings rows, inserts and patches go through. */
public val jazzJson: Json = Json {
    ignoreUnknownKeys = true
    encodeDefaults = false
    explicitNulls = false
}

/** Matching rows and the time the server answered at, in Unix milliseconds. */
public data class AsOfRows<Row>(val rows: List<Row>, val asOf: Long)

/** The first matching row, if any, and the time the server answered at, in Unix milliseconds. */
public data class AsOfRow<Row>(val row: Row?, val asOf: Long)

/**
 * What changed in a subscription's result. The first delta is a [reset]
 * with the whole result in [added].
 */
public data class Delta<Row>(
    val added: List<Row>,
    val updated: List<Row>,
    val removed: List<String>,
    val reset: Boolean,
    val coalesced: Boolean,
)

/**
 * An open app. Every call may be made from any coroutine; [close] when done.
 *
 * A [JazzSession]'s client acts for the user signed in when the session
 * gave it. Once that user signs out or changes, the client is replaced: its
 * calls (and subscriptions) fail with [JazzException.Replaced] and it never
 * recovers. Take the new client from [JazzSession.clients].
 */
public class Jazz internal constructor(
    private val native: Native,
    /** The app's `JazzComputed`, for transforms and computed fields. */
    private val implementations: Any? = null,
    /** Where blocking native calls run ([JazzConfig.dispatcher]). */
    private val dispatcher: CoroutineDispatcher = ioDispatcher,
    /** The persistent store's directory, canonical, so a reopen waits for this app's teardown. */
    private val store: String? = null,
    /** Set by [close]; also stops the bearer provider being asked. */
    private val closedFlag: AtomicBoolean = AtomicBoolean(false),
    /** A [JazzSession]'s client: the session signs in, out and links, not it. */
    private val ofSession: Boolean = false,
) : AutoCloseable {
    public companion object {
        /** How [open] reaches jazz-ffi; replace it to open through something else. */
        @Volatile
        public var opener: Native.Opener = platformOpener()

        /**
         * Teardowns still running, by store directory: [close] returns before
         * the native core has let go of the store, and an open of the same
         * directory waits for that instead of sharing the store with it.
         */
        private val teardowns = AtomicReference<Map<String, kotlinx.coroutines.CompletableDeferred<Unit>>>(emptyMap())

        /** Waits for a closed app's teardown on [store], if one is running. */
        private suspend fun awaitTeardown(store: String) {
            val teardown = teardowns.load()[store] ?: return
            try {
                teardown.await()
            } catch (e: kotlinx.coroutines.CancellationException) {
                throw e
            } catch (_: Throwable) {
                // Its shutdown failed: the store is let go of all the same.
            }
        }

        /** Opens the app [app] (the text of its `jazz.app.json`), as generated bindings' `open` does. */
        public suspend fun open(app: String, config: JazzConfig, implementations: Any? = null): Jazz {
            val store = if (config.storage == Storage.Persistent) config.dataDir?.let { canonicalPath(it) } else null
            // A previous app on this directory may still be tearing down.
            store?.let { awaitTeardown(it) }
            val closed = AtomicBoolean(false)
            // Given back already off the caller's thread: close it there, not in the background.
            return startHandle(config.dispatcher, giveBack = { it.startClose(inline = true) }) {
                if (config.serverUrl != null && config.auth == null) {
                    throw JazzException.Refused(
                        "connecting to ${config.serverUrl} needs JazzConfig.auth (a device account, or your backend's sign-in). " +
                            "Kotlin is for apps; your app's main backend runs in TypeScript.",
                    )
                }
                val json = config.toJson(app)
                val encryption = config.encryption
                // The native core asks on a thread of its own: blocking there is fine.
                val bearer = (config.auth as? JazzAuth.Bearer)?.let { auth ->
                    { reason: String ->
                        // Once closed, the provider isn't asked any more: a failed fetch, never a sign-out.
                        if (closed.load()) throw JazzException.Closed()
                        blockOn { auth.token(TokenReason.of(reason)) }
                    }
                }
                val native = when {
                    encryption != null -> opener.openWithStore(json, encryption.store, bearer)
                    bearer != null -> opener.openWithTokens(json, bearer)
                    else -> opener.open(json)
                }
                Jazz(native, implementations, config.dispatcher, store, closed)
            }
        }
    }

    /** The app's end-to-end encryption: its account, devices, recovery and keys (see [Encryption]). */
    public val encryption: Encryption get() = Encryption(native) { call -> io(call) }

    /**
     * The end user's session: [SessionState.SignedIn] with who, `Expired`
     * or `SignedOut`, as it changes; `null` for a local app or a backend.
     */
    public val session: StateFlow<SessionState?> by lazy {
        stateFlow(sync = false, initial = native.sessionState()?.let(SessionState::parse)) { SessionState.parse(it) }
            .also { sessionFlow = it }
            .asStateFlow()
    }

    /** [session]'s flow once read, so [close] can end it as signed out. */
    @Volatile private var sessionFlow: MutableStateFlow<SessionState?>? = null

    /** How the app syncs ([SyncStatus.Connected], `Offline`, …), as it changes. */
    public val syncStatus: StateFlow<SyncStatus> by lazy { stateFlow(sync = true, initial = SyncStatus.parse(native.syncStatus())) { SyncStatus.parse(it) }.asStateFlow() }

    private val watches = AtomicReference<List<() -> Unit>>(emptyList())

    private fun <T> stateFlow(sync: Boolean, initial: T, parse: (String) -> T): MutableStateFlow<T> {
        checkOpen()
        val flow = MutableStateFlow(initial)
        val stop = native.watch(sync) { json ->
            // A closing app ends each watch with {"kind":"closed"}: not a state.
            if (!isClosedNotice(json)) flow.value = parse(json)
        }
        watches.updateAtomic { it + stop }
        return flow
    }

    /** Stops syncing (TS's `disconnect`): reads and writes go on locally until [reconnect]. */
    public suspend fun disconnect(): Unit = io { native.disconnect() }

    /** Syncs again after [disconnect]. */
    public suspend fun reconnect(): Unit = io { native.reconnect() }

    /**
     * Closes the app and deletes its local store (e.g. on sign-out from a
     * shared device). One app at a time has a store open, so no other can be
     * holding it. If it fails the app is closed too, unless it was refused
     * ([JazzException.Refused]) with the app still open. Closed, [session]
     * reads `SignedOut`.
     */
    public suspend fun deleteClientStorage() {
        // Refused, as jazz-ffi reports it: the app is still open.
        if (ofSession) throw JazzException.Refused("deleting the store of a JazzSession's client isn't supported: close the session")
        // Another app on this store that was just closed may still be letting go of it.
        store?.let { awaitTeardown(it) }
        deleteNow()
    }

    private suspend fun deleteNow(): Unit = io {
        // Inside io: a cancelled caller gets no result back, and the handle is gone all the same.
        try {
            native.deleteClientStorage()
        } catch (e: JazzException.Refused) {
            if (runCatching { native.account() }.exceptionOrNull() is JazzException.Closed) endWatches()
            throw e
        } catch (e: Throwable) {
            endWatches()
            throw e
        }
        endWatches()
    }

    /**
     * Each write the server refused that nobody waited on (a local-first
     * write, not at [WriteTier.Global]), as TS's `onMutationError`.
     * Collecting starts watching.
     */
    public val mutationErrors: Flow<MutationError> get() = callbackFlow {
        val cancel = startHandle(dispatcher, giveBack = { it() }) {
            checkOpen()
            native.watchMutationErrors { json ->
                // The app closing ends the watch: the Flow completes.
                if (isClosedNotice(json)) close() else trySend(MutationError.parse(json))
            }
        }
        awaitClose { cancel() }
    }.buffer(Channel.UNLIMITED)

    /** Every upload of large values under way, and the few that finished last, oldest first, then the followed downloads ([downloadProgressChanges]). */
    public suspend fun transfers(): List<Transfer> = io { Transfer.parseList(native.transfers()) }

    /**
     * The transfers whose progress changed, as they change: each change of
     * state at once, progress within a state at most every 100 ms.
     * Collecting starts watching.
     */
    public val transferChanges: Flow<List<Transfer>> get() = callbackFlow {
        val cancel = startHandle(dispatcher, giveBack = { it() }) {
            checkOpen()
            native.watchTransfers { json ->
                // The app closing ends the watch: the Flow completes.
                if (isClosedNotice(json)) close() else trySend(Transfer.parseList(json))
            }
        }
        awaitClose { cancel() }
    }.buffer(Channel.UNLIMITED)

    /** How far one write's upload ([transaction], as a [Write] or [Transfer] names it) has got; `null` if unknown. */
    internal suspend fun transferProgress(transaction: String): TransferProgress? =
        io { native.transferProgress(transaction)?.let(TransferProgress::parse) }

    /** How much of [column]'s large value in row [id] this app holds; `null` for a value held inline. */
    public suspend fun downloadProgress(table: BaseTable<*, *>, id: String, column: Column<*>): TransferProgress? =
        io { native.downloadProgress(table.tableName, id, column.name)?.let(TransferProgress::parse) }

    /**
     * Follows the download of [column]'s large value in row [id]: how much
     * of it this app holds, where it starts first, then as its chunks land
     * (each change of state at once, progress within a state at most every
     * 100 ms), until collection stops. While followed, the value is in
     * [transfers]. For a value held inline it emits nothing. Following
     * fetches nothing: reading the value does.
     */
    public fun downloadProgressChanges(table: BaseTable<*, *>, id: String, column: Column<*>): Flow<TransferProgress> =
        callbackFlow {
            val name = table.tableName
            val ours = { t: Transfer -> t.direction == TransferDirection.Download && t.table == name && t.id == id && t.column == column.name }
            // Listening before the watch starts: the watch reports where it starts.
            val stopListening = startHandle(dispatcher, giveBack = { it() }) {
                checkOpen()
                native.watchTransfers { json ->
                    if (isClosedNotice(json)) close() else Transfer.parseList(json).filter(ours).forEach { trySend(it.progress) }
                }
            }
            val watch = try {
                io { native.watchDownload(name, id, column.name) }
            } catch (e: Throwable) {
                stopListening()
                throw e
            }
            // A value held inline has nothing to download.
            if (watch == null) close()
            awaitClose {
                stopListening()
                if (watch != null) native.unwatchDownload(watch)
            }
        }.buffer(Channel.UNLIMITED)

    /**
     * Keeps the large [columns] (bytes or long strings) of every row [query]
     * matches on this device: their whole values download now, and so do
     * those of rows that join the query later and of new versions, while the
     * app is online. The keep is saved, so it outlives a restart; keeping the
     * same query and columns again returns the same [KeepId]. To keep one
     * row, query it by id.
     */
    public suspend fun <Row : Any> keepOffline(query: Query<Row>, vararg columns: Column<*>): KeepId = io {
        val json = native.keepOffline(query.toJson(), columns.map { it.name })
        KeepId((jazzJson.parseToJsonElement(json) as JsonObject)["id"]!!.jsonPrimitive.long)
    }

    /** Stops keeping [id]. What was downloaded stays until its row changes. */
    public suspend fun releaseOffline(id: KeepId): Unit = io { native.releaseOffline(id.value) }

    /** How much of what [id] keeps is on this device, summed over its query's rows; `null` when not kept. */
    public suspend fun keptProgress(id: KeepId): TransferProgress? =
        io { native.keptProgress(id.value)?.let(TransferProgress::parse) }

    /** What this device keeps offline. */
    public suspend fun keptOffline(): List<Kept> = io { Kept.parseList(native.keptOffline()) }

    private fun isClosedNotice(json: String): Boolean =
        json.contains("\"kind\"") &&
            ((jazzJson.parseToJsonElement(json) as? JsonObject)?.get("kind") as? JsonPrimitive)?.content == "closed"

    /** Asks the [JazzAuth.Bearer] provider for a fresh token ([TokenReason.Refresh]), e.g. after an `Expired` session. */
    public suspend fun refreshSession(): Unit = io { native.refresh() }

    /**
     * Signs the end user out, and closes the app: [session] reads
     * `SignedOut` when this returns or throws. On a [JazzSession]'s client
     * it throws [JazzException.NotSupported], and the client stays open: use
     * [JazzSession.signOut].
     */
    public suspend fun signOut(): Unit = io {
        notOfSession("signOut on a JazzSession's client: use JazzSession.signOut")
        try {
            native.signOut()
        } finally {
            // Whatever it threw, the handle is gone. And jazz-ffi may end the
            // watches (`closed`) before it delivers the final `signedOut`
            // state, so set it here, as [close] does.
            endWatches()
        }
    }

    /**
     * Links this device account to the user's account with your app's own
     * sign-in ([bearer]): the session becomes that user's. Returns them.
     * This app's later writes still carry the device's login until it is
     * opened again with the bearer; a [JazzSession]'s
     * [JazzSession.linkDeviceAccount] goes on with a client for the linked
     * login at once. On a [JazzSession]'s client this throws
     * [JazzException.NotSupported].
     */
    public suspend fun link(bearer: String): JazzUser = io {
        notOfSession("link on a JazzSession's client: use JazzSession.linkDeviceAccount")
        (SessionState.parse("""{"status":"signedIn","user":${native.link(bearer)}}""") as SessionState.SignedIn).user
    }

    /**
     * Inserts row [id] as [row], or sets the columns [row] gives if it exists;
     * returns it as written. With [tier] [WriteTier.Global] it returns once the
     * sync server accepted it, and a refusal throws ([JazzException.Permission]).
     */
    public suspend fun <Row : Any, Insert : Any, P : Patch> upsert(
        table: Table<Row, Insert, P>,
        id: String,
        row: Insert,
        tier: WriteTier? = null,
    ): Row = io {
        val json = insertJson(table, row)
        val stored = if (tier == null) native.upsert(table.tableName, id, json) else native.upsertAt(table.tableName, id, json, tier.wire)
        decodeStored(table, stored)
    }

    /** The signature before `tier`, for code compiled against it. */
    @Deprecated("Binary compatibility", level = DeprecationLevel.HIDDEN)
    public suspend fun <Row : Any, Insert : Any, P : Patch> upsert(table: Table<Row, Insert, P>, id: String, row: Insert): Row =
        upsert(table, id, row, null)

    /**
     * Inserts [row] with [column]'s value streamed from [data] (e.g. a file:
     * `jazz.insertStreaming(Files, NewFile(name = "a.mov"), Files.content, file.inputStream().chunks())`).
     * Nothing is written if [data] fails or the call is cancelled before [data]
     * completes; a cancellation after that may still write it. The [Write]
     * holds the row ([Write.value]) and follows its value's upload.
     */
    public suspend fun <Row : Any, Insert : Any> insertStreaming(
        table: BaseTable<Row, Insert>,
        row: Insert,
        column: Column<*>,
        data: Flow<ByteArray>,
    ): Write<Row> = stream(table, column, "insert", null, insertJson(table, row), data)

    /**
     * Replaces [column] of row [id] with a value streamed from [data].
     * Nothing is written if [data] fails or the call is cancelled before [data]
     * completes; a cancellation after that may still write it.
     */
    public suspend fun <Row : Any> updateStreaming(table: Table<Row, *, *>, id: String, column: Column<*>, data: Flow<ByteArray>): Write<Row> =
        stream(table, column, "update", id, null, data)

    /**
     * [upsert], with [column]'s value streamed from [data].
     * Nothing is written if [data] fails or the call is cancelled before [data]
     * completes; a cancellation after that may still write it.
     */
    public suspend fun <Row : Any, Insert : Any, P : Patch> upsertStreaming(
        table: Table<Row, Insert, P>,
        id: String,
        row: Insert,
        column: Column<*>,
        data: Flow<ByteArray>,
    ): Write<Row> = stream(table, column, "upsert", id, insertJson(table, row), data)

    private suspend fun <Row : Any> stream(
        table: BaseTable<Row, *>,
        column: Column<*>,
        kind: String,
        id: String?,
        row: String?,
        data: Flow<ByteArray>,
    ): Write<Row> {
        val upload = startHandle(dispatcher, giveBack = { it.abort() }) { checkOpen(); native.beginUpload(table.tableName, column.name, kind, id, row) }
        try {
            data.collect { chunk -> io { upload.push(chunk) } }
            val stored = decodeStored(table, io { upload.finish() })
            return Write(stored, upload.transaction(), this)
        } catch (e: Throwable) {
            // Even once the app is closed: aborting gives the upload back.
            withContext(NonCancellable) { ioAlways { runCatching { upload.abort() } } }
            throw e
        }
    }

    /**
     * Brings back deleted row [id] of [table], as it was or with [row] as its content; returns it.
     * A restore is checked against the update policy, so it takes a [Table], not a [BaseTable].
     */
    public suspend fun <Row : Any, Insert : Any> restore(table: Table<Row, Insert, *>, id: String, row: Insert? = null): Row =
        io { decodeStored(table, native.restore(table.tableName, id, row?.let { insertJson(table, it) })) }

    /** Every row [query] matches, read at [tier] (by default local-first). */
    public suspend fun <Row : Any> all(query: Query<Row>, tier: ReadTier? = null): List<Row> = io {
        val json = if (tier == null) native.all(query.toJson()) else native.allAt(query.toJson(), tier.wire)
        decodeAll(query, json)
    }

    /** The first row [query] matches, or `null`, read at [tier]. */
    public suspend fun <Row : Any> one(query: Query<Row>, tier: ReadTier? = null): Row? = io {
        val json = if (tier == null) native.one(query.toJson()) else native.oneAt(query.toJson(), tier.wire)
        json?.let { decode(query, jazzJson.parseToJsonElement(it) as JsonObject) }
    }

    /** Reads every matching row on the server as of [milliseconds] since the Unix epoch. */
    public suspend fun <Row : Any> allAsOf(query: Query<Row>, milliseconds: Long): AsOfRows<Row> = io {
        if (milliseconds < 0) throw JazzException.Refused("asOf must be a non-negative time in Unix milliseconds")
        val result = jazzJson.parseToJsonElement(native.allAsOf(query.toJson(), milliseconds)).jsonObject
        val rows = result.getValue("rows").jsonArray.map { decode(query, it.jsonObject) }
        AsOfRows(rows, result.getValue("asOf").jsonPrimitive.long)
    }

    /** Reads the first matching row on the server as of [milliseconds] since the Unix epoch. */
    public suspend fun <Row : Any> oneAsOf(query: Query<Row>, milliseconds: Long): AsOfRow<Row> = io {
        if (milliseconds < 0) throw JazzException.Refused("asOf must be a non-negative time in Unix milliseconds")
        val result = jazzJson.parseToJsonElement(native.oneAsOf(query.toJson(), milliseconds)).jsonObject
        val row = result.getValue("row").takeUnless { it == JsonNull }?.let { decode(query, it.jsonObject) }
        AsOfRow(row, result.getValue("asOf").jsonPrimitive.long)
    }

    /**
     * Inserts [row] into [table]; returns the stored row with its `id`. With
     * [tier] [WriteTier.Global] it returns once the sync server accepted it,
     * and a refusal throws ([JazzException.Permission]).
     */
    public suspend fun <Row : Any, Insert : Any> insert(
        table: BaseTable<Row, Insert>,
        row: Insert,
        tier: WriteTier? = null,
    ): Row = io {
        val json = insertJson(table, row)
        val stored = if (tier == null) native.insert(table.tableName, json) else native.insertAt(table.tableName, json, tier.wire)
        decodeStored(table, stored)
    }

    /** Changes the row [id] of [table]: `jazz.update(Tasks, id) { status(TaskStatus.Done) }`. */
    public suspend fun <Row : Any, Insert : Any, P : Patch> update(
        table: Table<Row, Insert, P>,
        id: String,
        tier: WriteTier? = null,
        patch: P.() -> Unit,
    ): Unit = io {
        val json = patchJson(table, patch)
        if (tier == null) native.update(table.tableName, id, json) else native.updateAt(table.tableName, id, json, tier.wire)
    }

    /** Deletes the row [id] of [table]. */
    public suspend fun delete(table: BaseTable<*, *>, id: String, tier: WriteTier? = null): Unit = io {
        if (tier == null) native.delete(table.tableName, id) else native.deleteAt(table.tableName, id, tier.wire)
    }

    /**
     * Sets text-merge column [column] (`"merge": "text"`, like StagePlan's
     * `tasks.notes`) of row [id] to [text], an edit of [editedFrom], the
     * value you last read: what others changed since is kept, merged.
     */
    public suspend fun editText(table: Table<*, *, *>, id: String, column: Column<out String?>, editedFrom: String, text: String): Unit =
        io { native.editText(table.tableName, id, column.name, editedFrom, text) }

    /**
     * Partial edits of row [id], with an optional [patch] of whole columns,
     * in one write: `jazz.edit(Tasks, id) { text(Tasks.notes, old, new) }`.
     */
    public suspend fun <P : Patch> edit(
        table: Table<*, *, P>,
        id: String,
        patch: (P.() -> Unit)? = null,
        edits: Edits.() -> Unit,
    ): Unit = io {
        val patchJson = patch?.let { patchJson(table, it) }
        native.edit(table.tableName, id, patchJson, Edits().apply(edits).toJson())
    }

    /** Whether this user may read row [id] of [table]: the server's advice, or `null` when it can't say. */
    public suspend fun canRead(table: BaseTable<*, *>, id: String): Boolean? = io { native.can(table.tableName, "read", idArgs(id)) }

    /** Whether this user may insert [row] into [table]; `null` when the server can't say. */
    public suspend fun <Row : Any, Insert : Any> canInsert(table: BaseTable<Row, Insert>, row: Insert): Boolean? = io {
        native.can(table.tableName, "insert", "{\"row\":${insertJson(table, row)}}")
    }

    /** Whether this user may make [patch] (or any change, without one) to row [id] of [table]. */
    public suspend fun <P : Patch> canUpdate(table: Table<*, *, P>, id: String, patch: (P.() -> Unit)? = null): Boolean? = io {
        val row = patch?.let { ",\"row\":${patchJson(table, it)}" } ?: ""
        native.can(table.tableName, "update", "{\"id\":${JsonPrimitive(id)}$row}")
    }

    /** Whether this user may delete row [id] of [table]. */
    public suspend fun canDelete(table: BaseTable<*, *>, id: String): Boolean? = io { native.can(table.tableName, "delete", idArgs(id)) }

    private fun idArgs(id: String): String = "{\"id\":${JsonPrimitive(id)}}"

    /**
     * Returns once every write made so far reached [tier]; throws if the server refused one.
     * Cancelling the caller, or `withTimeout`, ends the wait at once, as for every
     * call that waits on the server (global writes, remote reads).
     */
    public suspend fun waitForSync(tier: WriteTier = WriteTier.Global): Unit = io { native.waitForSync(tier.wire) }

    /**
     * Runs [block] in a transaction: its reads see its own writes, and its
     * writes apply together. By default (as TS's `transaction`) its writes
     * merge with concurrent ones; with [serializable] a commit that conflicts
     * with a concurrent one throws [JazzException.Conflict] instead. It commits when [block] returns (at [tier]:
     * with [WriteTier.Global] it returns once the server accepted it) and
     * rolls back when [block] throws, rethrowing. Returns [block]'s value.
     * If the caller is cancelled before the commit starts (while [block]
     * runs, or as it returns), it rolls back and throws the cancellation.
     * Once the commit has started it stands, and this returns [block]'s value.
     *
     * ```kotlin
     * val moved = jazz.transaction { tx ->
     *     val task = tx.one(Tasks.where(Tasks.id eq id)) ?: return@transaction false
     *     tx.update(Tasks, task.id) { status(TaskStatus.Done) }
     *     true
     * }
     * ```
     */
    public suspend fun <T> transaction(
        tier: WriteTier? = null,
        serializable: Boolean = false,
        block: suspend (Transaction) -> T,
    ): T {
        val native = startHandle(dispatcher, giveBack = { it.rollback() }) { checkOpen(); if (serializable) native.begin() else native.beginMergeable() }
        val tx = Transaction(native)
        val result = try {
            // Checked here, so a cancellation rolls back too.
            block(tx).also { currentCoroutineContext().ensureActive() }
        } catch (e: Throwable) {
            withContext(NonCancellable) { tx.end { runCatching { native.rollback() } } }
            throw e
        }
        withContext(NonCancellable) { tx.end { native.commit(tier?.wire) } }
        return result
    }

    /**
     * A transaction [transaction] hands its block. Calls are serialized (the
     * native transaction takes one thread at a time); after the block it
     * throws [JazzException.Closed].
     */
    public inner class Transaction internal constructor(private val tx: NativeTransaction) {
        private val lock = Mutex()
        private var ended = false

        private suspend fun <T> run(block: () -> T): T = lock.withLock {
            if (ended) throw JazzException.Closed()
            try {
                io(block)
            } catch (e: JazzException.StillQueued) {
                // The write is only staged here, not queued for the server: a
                // cancelled caller gets its cancellation, which rolls it back.
                currentCoroutineContext().ensureActive()
                throw e
            }
        }

        /** Commits or rolls back: even once the app is closed, so a rollback after [close] still reaches the native core. */
        internal suspend fun end(block: () -> Unit): Unit = lock.withLock {
            if (ended) throw JazzException.Closed()
            ended = true
            ioAlways(block)
        }

        public suspend fun <Row : Any> all(query: Query<Row>): List<Row> = run { decodeAll(query, tx.all(query.toJson())) }

        public suspend fun <Row : Any> one(query: Query<Row>): Row? =
            run { tx.one(query.toJson())?.let { decode(query, jazzJson.parseToJsonElement(it) as JsonObject) } }

        public suspend fun <Row : Any, Insert : Any> insert(table: BaseTable<Row, Insert>, row: Insert): Row =
            run { decodeStored(table, tx.insert(table.tableName, insertJson(table, row))) }

        public suspend fun <Row : Any, Insert : Any, P : Patch> update(
            table: Table<Row, Insert, P>,
            id: String,
            patch: P.() -> Unit,
        ): Unit = run { tx.update(table.tableName, id, patchJson(table, patch)) }

        public suspend fun delete(table: BaseTable<*, *>, id: String): Unit = run { tx.delete(table.tableName, id) }

        /** [Jazz.upsert], in the transaction. */
        public suspend fun <Row : Any, Insert : Any, P : Patch> upsert(table: Table<Row, Insert, P>, id: String, row: Insert): Row =
            run { decodeStored(table, tx.upsert(table.tableName, id, insertJson(table, row))) }

        /** [Jazz.restore], in the transaction. */
        public suspend fun <Row : Any, Insert : Any> restore(table: Table<Row, Insert, *>, id: String, row: Insert? = null): Row =
            run { decodeStored(table, tx.restore(table.tableName, id, row?.let { insertJson(table, it) })) }

        /** [Jazz.editText], in the transaction. */
        public suspend fun editText(table: Table<*, *, *>, id: String, column: Column<out String?>, editedFrom: String, text: String): Unit =
            run { tx.editText(table.tableName, id, column.name, editedFrom, text) }

        /** [Jazz.edit], in the transaction. */
        public suspend fun <P : Patch> edit(
            table: Table<*, *, P>,
            id: String,
            patch: (P.() -> Unit)? = null,
            edits: Edits.() -> Unit,
        ): Unit = run { tx.edit(table.tableName, id, patch?.let { patchJson(table, it) }, Edits().apply(edits).toJson()) }
    }

    private fun <Row : Any> decodeAll(query: Query<Row>, json: String): List<Row> =
        (jazzJson.parseToJsonElement(json) as JsonArray).map { decode(query, it as JsonObject) }

    private fun <Row : Any, Insert : Any> insertJson(table: BaseTable<Row, Insert>, row: Insert): String {
        val values = jazzJson.encodeToJsonElement(table.insertSerializer, row) as JsonObject
        return table.toStored(values, implementations).toString()
    }

    private fun <Row : Any> decodeStored(table: BaseTable<Row, *>, json: String): Row {
        val stored = jazzJson.parseToJsonElement(json) as JsonObject
        return jazzJson.decodeFromJsonElement(table.rowSerializer, table.fromStored(stored, implementations))
    }

    private fun <P : Patch> patchJson(table: Table<*, *, P>, patch: P.() -> Unit): String {
        val values = jazzJson.parseToJsonElement(table.newPatch().apply(patch).toJson()) as JsonObject
        return table.toStored(values, implementations).toString()
    }

    /**
     * The deltas of [query]'s result as it changes, starting with a reset
     * holding the full result. Collecting subscribes; cancelling the
     * collection unsubscribes. Deltas carry no positions: use [watch] for
     * the ordered result.
     */
    public fun <Row : Any> subscribe(query: Query<Row>, tier: ReadTier? = null): Flow<Delta<Row>> = raw(query, tier).map { d ->
        Delta(
            added = d.added.map { decode(query, it) },
            updated = d.updated.map { decode(query, it) },
            removed = d.removed,
            reset = d.reset,
            coalesced = d.coalesced,
        )
    }

    /**
     * [query]'s whole result each time it changes, ordered as its `orderBy`
     * says (re-sorted here: deltas carry no positions). `limit`/`offset`
     * apply to the server's result, not to the re-sorted one.
     */
    public fun <Row : Any> watch(query: Query<Row>, tier: ReadTier? = null): Flow<List<Row>> = flow {
        val rows = LinkedHashMap<String, JsonObject>()
        raw(query, tier).collect { d ->
            if (d.reset) rows.clear()
            // A result's key: `$key` where the core sends one (a history or union
            // result, where one row id can be several results), else the row's id.
            for (key in d.removedKeys ?: d.removed) rows.remove(key)
            for (row in d.added + d.updated) rows[resultKey(row)] = row
            emit(query.sort(rows.values.toList()).map { decode(query, it) })
        }
    }.distinctUntilChanged()

    private fun resultKey(row: JsonObject): String =
        ((row["\$key"] ?: row["id"]) as JsonPrimitive).content

    private class RawDelta(
        val added: List<JsonObject>,
        val updated: List<JsonObject>,
        val removed: List<String>,
        val removedKeys: List<String>?,
        val reset: Boolean,
        val coalesced: Boolean,
    )

    private fun raw(query: Query<*>, tier: ReadTier?): Flow<RawDelta> = callbackFlow {
        // Kept as soon as the native core returns it: a cancel while
        // subscribing (withContext then throws) still unsubscribes.
        var cancel: (() -> Unit)? = null
        try {
            // A caller cancelled already subscribes to nothing.
            ensureActive()
            withContext(dispatcher + NonCancellable) {
                cancel = subscribeNative(
                query.toJson(),
                tier,
                onDelta = { json ->
                    val o = jazzJson.parseToJsonElement(json) as JsonObject
                    // Never dropped: a lost delta would leave `watch`'s result wrong for good.
                    trySendBlockingCompat(
                        RawDelta(
                            added = (o["added"] as? JsonArray)?.objects() ?: emptyList(),
                            updated = (o["updated"] as? JsonArray)?.objects() ?: emptyList(),
                            removed = o["removed"]?.jsonArray?.map { it.jsonPrimitive.content } ?: emptyList(),
                            removedKeys = o["removedKeys"]?.jsonArray?.map { it.jsonPrimitive.content },
                            reset = o["reset"]?.jsonPrimitive?.booleanOrNull ?: false,
                            coalesced = o["coalesced"]?.jsonPrimitive?.booleanOrNull ?: false,
                        ),
                    )
                },
                // jazz-ffi ends every open subscription with one last error, by kind
                // (`closed` when the app closes).
                onError = { kind, message -> close(JazzException.of(kind, message)) },
            )
            }
            awaitClose()
        } finally {
            cancel?.invoke()
        }
    }.buffer(Channel.UNLIMITED)

    private fun subscribeNative(
        query: String,
        tier: ReadTier?,
        onDelta: (String) -> Unit,
        onError: (kind: String, message: String) -> Unit,
    ): () -> Unit {
        checkOpen()
        return if (tier == null) native.subscribe(query, onDelta, onError) else native.subscribeAt(query, tier.wire, onDelta, onError)
    }

    private fun <Row : Any> decode(query: Query<Row>, row: JsonObject): Row =
        jazzJson.decodeFromJsonElement(query.rowSerializer, prepareRow(query.source, query.includes, row, implementations))

    /** The background teardown [close] started, once started. */
    private val closing = AtomicReference<kotlinx.coroutines.CompletableDeferred<Unit>?>(null)

    /**
     * Closes the app, and returns at once, so it's safe on Android's main
     * thread and at the end of `use {}`. From when it returns, new calls
     * throw [JazzException.Closed], open subscriptions (and `watch`es) end
     * with it, the session reads `SignedOut`, and a [JazzAuth.Bearer]
     * provider isn't asked again. Calls already running end with
     * [JazzException.Closed] as the native core shuts down, which finishes
     * in the background (it may still wait for local work in progress):
     * [closeAndWait] waits for that, and opening the same `dataDir` in this
     * process, or deleting it, waits for it by itself (another process may
     * be refused until the teardown ends). Closing again does nothing, so
     * `use {}` and an explicit `close()` mix. It never throws: a failed
     * shutdown reaches [closeAndWait], and the app is closed all the same.
     */
    override fun close() {
        startClose()
    }

    /**
     * [close], then waits until the native core has shut down and let go of
     * the store, and throws what that shutdown threw. Cancelling the wait
     * doesn't stop the shutdown.
     */
    public suspend fun closeAndWait() {
        startClose().await()
    }

    private fun startClose(inline: Boolean = false): kotlinx.coroutines.CompletableDeferred<Unit> {
        val mine = kotlinx.coroutines.CompletableDeferred<Unit>()
        if (!closing.compareAndSet(null, mine)) return closing.load()!!
        closedFlag.store(true)
        store?.let { teardowns.updateAtomic { map -> map + (it to mine) } }
        endWatches()
        val shutDown = {
            try {
                native.close()
                mine.complete(Unit)
            } catch (e: Throwable) {
                mine.completeExceptionally(e)
            } finally {
                store?.let { teardowns.updateAtomic { map -> if (map[it] === mine) map - it else map } }
            }
        }
        // Not a daemon thread: a JVM program that ends right after close()
        // still lets the store shut down cleanly.
        if (inline) shutDown() else startThread("jazz-close") { shutDown() }
        return mine
    }

    /** A session's client leaves signing in and out to its session: not supported, as in jazz-ffi, with [message]. */
    private fun notOfSession(message: String) {
        if (ofSession) throw JazzException.NotSupported(message)
    }

    /** Whether [close] (or a sign-out, or a deletion) ended it. */
    internal val isClosed: Boolean get() = closedFlag.load()

    private fun checkOpen() {
        if (closedFlag.load()) throw JazzException.Closed()
    }

    /** The app closed: stop watching, and an end user's session reads as signed out. */
    private fun endWatches() {
        watches.exchange(emptyList()).forEach { runCatching { it() } }
        sessionFlow?.let { flow -> if (flow.value != null) flow.value = SessionState.SignedOut }
    }

    /** [controlledIo] on an open app. */
    private suspend fun <T> io(block: () -> T): T {
        checkOpen()
        return controlledIo(dispatcher, native::newCall, block)
    }

    /** [io] without the closed check, nor a control: for what gives a handle back (rollback, abort), which ignores controls anyway. */
    private suspend fun <T> ioAlways(block: () -> T): T = withContext(dispatcher) { block() }
}

/**
 * [block] on [dispatcher], as one native call (made by [newCall]) that a cancelled caller (or
 * `withTimeout`) cuts short: its wait on the server ends at once. A write
 * cut short after it committed locally throws [JazzException.StillQueued],
 * even past a cancellation: it may still reach the server.
 */
internal suspend fun <T> controlledIo(dispatcher: CoroutineDispatcher, newCall: () -> NativeCall?, block: () -> T): T {
    // A caller cancelled already starts nothing, not even its call.
    currentCoroutineContext().ensureActive()
    val call = newCall() ?: return withContext(dispatcher) { block() }
    var cancelledBy: CancellationException? = null
    try {
        // Not withContext, whose block can't be interrupted: a cancelled caller
        // would wait for the server.
        return coroutineScope {
            val running = async(dispatcher) { call.run(block) }
            try {
                running.await()
            } catch (e: CancellationException) {
                cancelledBy = e
                call.cancel()
                throw e
            }
        }
    } catch (e: JazzException.StillQueued) {
        // On the innermost one: kotlinx may have wrapped it in a copy.
        cancelledBy?.let { cancel -> runCatching { generateSequence<Throwable>(e) { it.cause }.last().initCauseCompat(cancel) } }
        throw e
    }
}

/** A watch's last state when the app (or session) closes: `{"kind": "closed"}`. */
internal fun isClosedNotice(json: String): Boolean =
    json.contains("\"kind\"") &&
        ((jazzJson.parseToJsonElement(json) as? JsonObject)?.get("kind") as? JsonPrimitive)?.content == "closed"
