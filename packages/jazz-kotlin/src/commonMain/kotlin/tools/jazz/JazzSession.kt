package tools.jazz

import kotlin.concurrent.atomics.AtomicBoolean
import kotlin.concurrent.atomics.AtomicReference
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.firstOrNull
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive

/**
 * Who an app is signed in as, followed over time, as TS's `JazzSession`
 * and Swift's: it signs in and out (through your backend's sign-in or as a
 * device account) and hands out a [Jazz] client for the user signed in now,
 * replacing it when the user changes.
 *
 * ```kotlin
 * val session = JazzSession.open(app, config, start = JazzSession.Start.Device)
 * val jazz = session.client()                // once someone is signed in
 * session.clients.collect { jazz -> … }      // each time the user changes
 * ```
 *
 * A client kept past a change of user fails with [JazzException.Replaced],
 * and never recovers: take the new one from [clients]. The session doesn't
 * close replaced clients (their calls would then say `Closed`, not
 * `Replaced`): drop them, and their native handles are freed when collected,
 * or `close()` them yourself. Close the session, not its current client,
 * when done ([close]).
 */
public class JazzSession private constructor(
    private val native: NativeSession,
    private val implementations: Any?,
    private val dispatcher: CoroutineDispatcher,
    /** Set by [close]; also stops the bearer provider being asked. */
    private val closedFlag: AtomicBoolean,
) : AutoCloseable {
    /** How a session starts. */
    public enum class Start(internal val wire: String) {
        /** Follow your backend: whoever [JazzAuth.Bearer] names is signed in, and no one without a token. Needs a bearer. */
        Backend("backend"),

        /** As the device account this device keeps (a new one if none): a guest who needs no sign-in. */
        Device("device"),

        /** No one signed in. */
        SignedOut("signed-out"),
    }

    public companion object {
        /**
         * Opens a session of the app [app] (the text of its `jazz.app.json`,
         * as generated bindings' `openSession` passes it), syncing through
         * [JazzConfig.serverUrl] (needed, as is [JazzConfig.appId]).
         *
         * - [JazzConfig.auth]: [JazzAuth.Bearer], your backend's sign-in
         *   (asked again on [refresh]), or `null`. Not a
         *   [JazzAuth.DeviceAccount]: the session keeps its device account's
         *   key itself, in `dataDir/device.key` with [Storage.Persistent].
         * - [start]: by default [Start.Backend] with a bearer, else [Start.Device].
         * - [linkGuest]: a user the bearer names who has no account yet takes
         *   over the device account signed in before (as TS); `false` leaves
         *   that to [linkDeviceAccount].
         * - Each account's store is under `dataDir/<account>/`.
         */
        public suspend fun open(
            app: String,
            config: JazzConfig,
            start: Start? = null,
            linkGuest: Boolean = true,
            implementations: Any? = null,
        ): JazzSession {
            currentCoroutineContext().ensureActive()
            if (config.auth is JazzAuth.DeviceAccount) {
                throw JazzException.Refused(
                    "a JazzSession keeps its device account's key itself: open it with JazzAuth.Bearer or no auth " +
                        "(Start.Device for a device account), and restoreDeviceAccount(key) for a key you kept",
                )
            }
            if (config.encryption != null) throw JazzException.NotSupported("end-to-end encryption in a JazzSession")
            val auth = config.auth as? JazzAuth.Bearer
            val json = JsonObject(
                jazzJson.parseToJsonElement(config.toJson(app)).jsonObject +
                    mapOf(
                        "initial" to JsonPrimitive((start ?: if (auth != null) Start.Backend else Start.Device).wire),
                        "linkGuest" to JsonPrimitive(linkGuest),
                    ),
            ).toString()
            val closed = AtomicBoolean(false)
            // The native core asks on a thread of its own: blocking there is fine.
            val bearer = auth?.let {
                { reason: String ->
                    // Once closed, the provider isn't asked any more: a failed fetch, never a sign-out.
                    if (closed.load()) throw JazzException.Closed()
                    blockOn { it.token(TokenReason.of(reason)) }
                }
            }
            // Given back already off the caller's thread: close it there.
            return startHandle(config.dispatcher, giveBack = { it.close() }) {
                Jazz.opener.openSession(json, bearer)
            }.let { JazzSession(it, implementations, config.dispatcher, closed) }
        }
    }

    /** Where the session is now. */
    public suspend fun snapshot(): SessionSnapshot = io { SessionSnapshot.parse(native.snapshot()) }

    /**
     * The session's snapshot each time it changes, the current one first.
     * It completes once the session closes. Collecting starts watching.
     */
    public val snapshots: Flow<SessionSnapshot> get() = callbackFlow {
        val cancel = startHandle(dispatcher, giveBack = { it() }) {
            checkOpen()
            native.watch { json ->
                if (isClosedNotice(json)) close() else trySend(SessionSnapshot.parse(json))
            }
        }
        awaitClose { cancel() }
    }.buffer(Channel.UNLIMITED)

    /**
     * The client of the user signed in, each time that changes, as TS's
     * `followDb`: a client when someone is signed in (a sign-in, a switch of
     * user), `null` when that client stops being usable (a sign-out, or a
     * switch under way). It completes once the session closes.
     */
    public val clients: Flow<Jazz?> get() = flow {
        var last: Jazz? = null
        var gave = false
        snapshots.collect { snapshot ->
            val next = if (snapshot.status == SessionSnapshot.Status.Ready) {
                try {
                    client()
                } catch (_: JazzException.NoUser) {
                    // Signed out since: the snapshot that says so comes next.
                    null
                } catch (_: JazzException.Replaced) {
                    // Switched again since: the next snapshot gives its client.
                    null
                }
            } else {
                null
            }
            // Each client once, and null only after a client.
            if (gave && next === last) return@collect
            if (next == null && !gave) return@collect
            last = next
            gave = true
            emit(next)
        }
    }

    /** The client of the latest epoch fetched, and that epoch. */
    private val current = AtomicReference<Pair<Long, Jazz>?>(null)
    private val fetching = Mutex()

    /**
     * The client for the user signed in now, the same one until the user
     * changes. While the session starts or switches users it waits; it
     * throws [JazzException.NoUser] when no one is signed in (follow
     * [clients] to wait for a sign-in), [JazzException.Refused] with the
     * session's error when it failed, and [JazzException.Closed] once the
     * session is closed.
     */
    public suspend fun client(): Jazz {
        while (true) {
            val snapshot = snapshot()
            when (snapshot.status) {
                SessionSnapshot.Status.Starting, SessionSnapshot.Status.Transitioning -> {
                    // Until it settles (or closes: the next snapshot() says so).
                    snapshots.firstOrNull {
                        it.status != SessionSnapshot.Status.Starting && it.status != SessionSnapshot.Status.Transitioning
                    }
                    continue
                }
                SessionSnapshot.Status.SignedOut ->
                    throw JazzException.NoUser(snapshot.status.wire, snapshot.error?.message ?: "no one is signed in")
                SessionSnapshot.Status.Error -> throw JazzException.Refused(snapshot.error?.message ?: "the session failed")
                SessionSnapshot.Status.Closed -> throw JazzException.Closed()
                SessionSnapshot.Status.Ready -> {}
            }
            val epoch = snapshot.clientEpoch
            fetching.withLock {
                current.load()?.let { (at, jazz) -> if (at == epoch && !jazz.isClosed) return jazz }
                val handle = startHandle(dispatcher, giveBack = { it.close() }) {
                    checkOpen()
                    native.jazz()
                }
                // The user may have changed while it was fetched: fetch again
                // then, so the client kept is the epoch's.
                if (snapshot().clientEpoch != epoch) {
                    // Closing a session's client leaves the session open.
                    kotlinx.coroutines.withContext(dispatcher + kotlinx.coroutines.NonCancellable) { runCatching { handle.close() } }
                } else {
                    val jazz = Jazz(handle, implementations, dispatcher, ofSession = true)
                    current.store(epoch to jazz)
                    return jazz
                }
            }
        }
    }

    /** Your app's sign-in changed (a sign-in or sign-out in your app): asks the bearer for the token now and follows who it names. */
    public suspend fun refresh(): Unit = io { native.refresh() }

    /** Signs in as a new device account. */
    public suspend fun createDeviceAccount(): Unit = io { native.createDeviceAccount() }

    /** Signs in as the device account [key] (`jazz-auth-v1:…`, from [exportDeviceKey]). */
    public suspend fun restoreDeviceAccount(key: String): Unit = io { native.restoreDeviceAccount(key) }

    /** Signs in again as the device account this device keeps. */
    public suspend fun reopenDeviceAccount(): Unit = io { native.reopenDeviceAccount() }

    /**
     * Keeps the signed-in device account and its data when its user signs
     * up (TS's `linkDeviceAccount`): your backend links it to the user the
     * bearer names now, and the session goes on as that user, with a new
     * client whose writes carry the linked login. The device account's
     * client is replaced ([JazzException.Replaced]).
     *
     * With memory storage, writes made while the link runs may be lost; the session then reports `unsynced`.
     */
    public suspend fun linkDeviceAccount(): Unit = io { native.linkDeviceAccount() }

    /** The device account's key (`jazz-auth-v1:…`): keep it as a password. */
    public suspend fun exportDeviceKey(): String = io { native.exportDeviceKey() }

    /** Signs out. The session stays open, [SessionSnapshot.Status.SignedOut]; the client is replaced. */
    public suspend fun signOut(): Unit = io { native.signOut() }

    /** Repeats what failed, as the snapshot's [SessionSnapshot.recovery] says. */
    public suspend fun retry(): Unit = io { native.retry() }

    /** The background teardown [close] started, once started. */
    private val closing = AtomicReference<CompletableDeferred<Unit>?>(null)

    /**
     * Closes the session and its client, and returns at once (safe on
     * Android's main thread). From when it returns, new calls throw
     * [JazzException.Closed], as do its clients' calls, [snapshots] and
     * [clients] complete, and a [JazzAuth.Bearer] provider isn't asked
     * again. The native session shuts down in the background:
     * [closeAndWait] waits for it. Closing again does nothing.
     */
    override fun close() {
        startClose()
    }

    /** [close], then waits until the native session has shut down, and throws what that threw. */
    public suspend fun closeAndWait() {
        startClose().await()
    }

    private fun startClose(): CompletableDeferred<Unit> {
        val mine = CompletableDeferred<Unit>()
        if (!closing.compareAndSet(null, mine)) return closing.load()!!
        closedFlag.store(true)
        startThread("jazz-session-close") {
            try {
                native.close()
                mine.complete(Unit)
            } catch (e: Throwable) {
                mine.completeExceptionally(e)
            }
        }
        return mine
    }

    private fun checkOpen() {
        if (closedFlag.load()) throw JazzException.Closed()
    }

    private suspend fun <T> io(block: () -> T): T {
        checkOpen()
        return controlledIo(dispatcher, native::newCall, block)
    }
}

/** Where a [JazzSession] is, as TS's `JazzSessionSnapshot`. */
public data class SessionSnapshot(
    val status: Status,
    /** Who is signed in; `null` when no one is. */
    val user: JazzUser?,
    /** Changes each time [JazzSession.client] would give another client. */
    val clientEpoch: Long,
    /** The operation that failed last, if one did. */
    val error: Failure?,
    /** What [JazzSession.retry] repeats, after a failure. */
    val recovery: Recovery?,
) {
    public enum class Status(internal val wire: String) {
        /** Opening; nothing to show yet. */
        Starting("starting"),

        /** [JazzSession.client] is usable. [error] may still be set: an operation failed and left the client as it was. */
        Ready("ready"),

        /** No one is signed in. [error] may say why. */
        SignedOut("signed-out"),

        /** Signing in, out, or switching users. */
        Transitioning("transitioning"),

        /** No usable client: opening, a sign-in or a reopen failed. [JazzSession.retry] tries again. */
        Error("error"),

        Closed("closed"),
    }

    /** What [JazzSession.retry] repeats. */
    public enum class Recovery(internal val wire: String) {
        /** The operation that failed; the client is as it was. */
        Action("action"),

        /** Reopening the signed-in account (or following the backend again). */
        Session("session"),
    }

    /** A failed operation: [kind] `signedOut`, `server`, `refused`, …. */
    public data class Failure(val kind: String, val message: String)

    internal companion object {
        fun parse(json: String): SessionSnapshot {
            val o = jazzJson.parseToJsonElement(json).jsonObject
            fun text(element: kotlinx.serialization.json.JsonElement?) = (element as? JsonPrimitive)?.takeUnless { it is JsonNull }?.content
            val status = text(o["status"])
            return SessionSnapshot(
                status = Status.entries.firstOrNull { it.wire == status } ?: Status.Error,
                user = (o["user"] as? JsonObject)?.let(JazzUser::parse),
                clientEpoch = text(o["clientEpoch"])?.toLongOrNull() ?: 0,
                error = (o["error"] as? JsonObject)?.let { Failure(text(it["kind"]) ?: "", text(it["message"]) ?: "") },
                recovery = text(o["recovery"])?.let { r -> Recovery.entries.firstOrNull { it.wire == r } },
            )
        }
    }
}
