package tools.jazz

import uniffi.jazz_ffi.JazzHandle
import uniffi.jazz_ffi.SubscriptionListener
import uniffi.jazz_ffi.PrivateStoreException as FfiStoreException
import uniffi.jazz_ffi.ScopeDocument as FfiScopeDocument
import uniffi.jazz_ffi.StoredDocument as FfiDocument
import uniffi.jazz_ffi.JazzException as FfiException

/** [Native] over the Kotlin bindings uniffi-bindgen generates for jazz-ffi. */
public class UniffiNative internal constructor(private val root: JazzHandle) : Native {
    private val closed = java.util.concurrent.atomic.AtomicBoolean(false)

    /** The view a [NativeCall] runs this thread's calls through. */
    private val view = ThreadLocal<JazzHandle?>()

    /** Calls go through the current call's view, if any: it shares the app. */
    private val handle: JazzHandle get() = view.get() ?: root

    override fun newCall(): NativeCall = object : NativeCall {
        private val lock = Any()
        private var cancelled = false

        // Made in run, so a call that never runs (its coroutine cancelled first) holds nothing.
        private var control: uniffi.jazz_ffi.CallControl? = null

        override fun <T> run(block: () -> T): T {
            val made = uniffi.jazz_ffi.CallControl(null)
            synchronized(lock) {
                control = made
                // Cancelled before it ran: its calls do nothing.
                if (cancelled) made.cancel()
            }
            try {
                val controlled = live { root.controlled(made) }
                view.set(controlled)
                try {
                    return block()
                } finally {
                    view.remove()
                    controlled.destroy()
                }
            } finally {
                synchronized(lock) { control = null }
                made.destroy()
            }
        }

        override fun cancel() {
            synchronized(lock) {
                cancelled = true
                control?.cancel()
            }
        }
    }

    /** [block] on the handle, or [JazzException.Closed] once [close] ran. */
    private inline fun <T> live(block: () -> T): T {
        if (closed.get()) throw JazzException.Closed()
        return call(block)
    }

    public companion object {
        @JvmStatic
        public fun open(configJson: String): Native = UniffiNative(call { JazzHandle.open(configJson) })

        @JvmStatic
        public fun openWithTokens(configJson: String, tokens: (String) -> String?): Native {
            return UniffiNative(call { JazzHandle.openWithTokens(configJson, tokenProvider(tokens)) })
        }

        internal fun tokenProvider(tokens: (String) -> String?): uniffi.jazz_ffi.TokenProvider =
            object : uniffi.jazz_ffi.TokenProvider {
                override fun token(reason: String): String? = try {
                    tokens(reason)
                } catch (e: Throwable) {
                    throw FfiException.Io(e.message ?: e.toString())
                }
            }

        /** Opens an app that declares end-to-end encryption with its private store. */
        @JvmStatic
        public fun openWithStore(configJson: String, store: PrivateStore, tokens: ((String) -> String?)?): Native {
            val privateStore = object : uniffi.jazz_ffi.PrivateStore {
                override fun openScope(scope: String): ULong = storeCall { store.openScope(scope).toULong() }

                override fun load(scope: String, doc: String): FfiDocument? = storeCall {
                    store.load(scope, doc)?.let { FfiDocument(it.bytes, it.revision.toULong()) }
                }

                override fun loadAll(scope: String, incarnation: ULong): List<FfiScopeDocument> = storeCall {
                    store.loadAll(scope, incarnation.toLong()).map { (doc, stored) ->
                        FfiScopeDocument(doc, stored.bytes, stored.revision.toULong())
                    }
                }

                override fun save(scope: String, incarnation: ULong, doc: String, bytes: ByteArray, expected: ULong?): ULong =
                    storeCall { store.save(scope, incarnation.toLong(), doc, bytes, expected?.toLong()).toULong() }

                override fun list(scope: String): List<String> = storeCall { store.list(scope) }
                override fun delete(scope: String): Unit = storeCall { store.delete(scope) }

                override fun protect(secret: ByteArray): ByteArray = storeCall {
                    try {
                        store.protect(secret).copyOf()
                    } finally {
                        secret.fill(0)
                    }
                }

                override fun unprotect(blob: ByteArray): ByteArray = storeCall {
                    val secret = store.unprotect(blob)
                    try {
                        secret.copyOf()
                    } finally {
                        secret.fill(0)
                    }
                }
            }
            val provider = tokens?.let(::tokenProvider)
            return UniffiNative(call { JazzHandle.openWithStore(configJson, privateStore, provider) })
        }

        private inline fun <T> storeCall(block: () -> T): T = try {
            block()
        } catch (_: PrivateStoreException.Conflict) {
            throw FfiStoreException.Conflict()
        } catch (_: PrivateStoreException.Wiped) {
            throw FfiStoreException.Wiped()
        } catch (e: Throwable) {
            throw FfiStoreException.Failed(e.message ?: e.toString())
        }

        @JvmStatic
        public fun generateDeviceKey(): String = call { uniffi.jazz_ffi.generateDeviceKey() }

        internal inline fun <T> call(block: () -> T): T = try {
            block()
        } catch (e: FfiException) {
            throw when (e) {
                is FfiException.Refused -> JazzException.Refused(e.reason)
                is FfiException.Io -> JazzException.Io(e.reason)
                is FfiException.Encryption -> if (e.io) JazzException.Io(e.reason, e.code)
                    else JazzException.Refused(e.reason, e.code)
                is FfiException.Closed -> JazzException.Closed()
                is FfiException.Permission -> JazzException.Permission(e.reason)
                is FfiException.NotSupported -> JazzException.NotSupported(e.reason)
                is FfiException.Conflict -> JazzException.Conflict(e.reason)
                is FfiException.Replaced -> JazzException.Replaced(e.reason)
                is FfiException.NoUser -> JazzException.NoUser(e.status, e.reason)
                // Cut short by its call's control, which only a cancelled coroutine
                // cancels: the caller gets its own cancellation instead, unless a
                // write was committed locally.
                is FfiException.Interrupted ->
                    if (e.queued) JazzException.StillQueued(e.reason) else kotlinx.coroutines.CancellationException(e.reason)
                // Kinds a newer jazz-ffi adds (e.g. NoAccount, Unsynced): refused, with its message.
                else -> JazzException.Refused(e.message ?: e.toString())
            }
        }
    }

    override fun account(): String? = live { handle.account() }
    override fun all(queryJson: String): String = live { handle.all(queryJson) }
    override fun one(queryJson: String): String? = live { handle.one(queryJson) }
    override fun insert(table: String, rowJson: String): String = live { handle.insert(table, rowJson) }
    override fun update(table: String, id: String, patchJson: String): Unit = live { handle.update(table, id, patchJson) }
    override fun delete(table: String, id: String): Unit = live { handle.delete(table, id) }

    override fun subscribe(queryJson: String, onDelta: (String) -> Unit, onError: (String, String) -> Unit): () -> Unit =
        listen(onDelta, onError) { handle.subscribe(queryJson, it) }

    private inline fun listen(
        crossinline onDelta: (String) -> Unit,
        crossinline onError: (String, String) -> Unit,
        subscribe: (SubscriptionListener) -> uniffi.jazz_ffi.Subscription,
    ): () -> Unit {
        val listener = object : SubscriptionListener {
            override fun onDelta(deltaJson: String) = onDelta(deltaJson)
            override fun onError(kind: String, message: String) = onError(kind, message)
        }
        val subscription = live { subscribe(listener) }
        return {
            try {
                subscription.cancel()
            } finally {
                subscription.destroy()
            }
        }
    }

    override fun allAsOf(queryJson: String, asOfMs: Long): String = live { handle.allAsOf(queryJson, asOfMs.toULong()) }
    override fun oneAsOf(queryJson: String, asOfMs: Long): String = live { handle.oneAsOf(queryJson, asOfMs.toULong()) }
    override fun allAt(queryJson: String, tier: String): String = live { handle.allAt(queryJson, tier) }
    override fun oneAt(queryJson: String, tier: String): String? = live { handle.oneAt(queryJson, tier) }
    override fun insertAt(table: String, rowJson: String, tier: String): String = live { handle.insertAt(table, rowJson, tier) }
    override fun updateAt(table: String, id: String, patchJson: String, tier: String): Unit =
        live { handle.updateAt(table, id, patchJson, tier) }
    override fun deleteAt(table: String, id: String, tier: String): Unit = live { handle.deleteAt(table, id, tier) }
    override fun upsertAt(table: String, id: String, rowJson: String, tier: String): String =
        live { handle.upsertAt(table, id, rowJson, tier) }
    override fun waitForSync(tier: String): Unit = live { handle.waitForSync(tier) }
    override fun sessionState(): String? = live { handle.sessionState() }
    override fun syncStatus(): String = live { handle.syncStatus() }
    override fun transfers(): String = live { handle.transfers() }
    override fun transferProgress(transaction: String): String? =
        live { handle.transferProgress(transaction) }.takeUnless { it == "null" }
    override fun downloadProgress(table: String, id: String, column: String): String? =
        live { handle.downloadProgress(table, id, column) }.takeUnless { it == "null" }
    override fun watchDownload(table: String, id: String, column: String): Long? =
        live { handle.watchDownload(table, id, column) }?.toLong()
    override fun unwatchDownload(watch: Long) {
        live { handle.unwatchDownload(watch.toULong()) }
    }
    override fun keepOffline(queryJson: String, columns: List<String>): String =
        live { handle.keepOffline(queryJson, columns) }
    override fun releaseOffline(id: Long): Unit = live { handle.releaseOffline(id) }
    override fun keptProgress(id: Long): String? = live { handle.keptProgress(id) }.takeUnless { it == "null" }
    override fun keptOffline(): String = live { handle.keptOffline() }
    override fun refresh(): Unit = live { handle.refresh() }
    override fun bundle(): String? = live { handle.bundle() }
    override fun memberAdd(table: String, id: String, accountId: String, tier: String?): String =
        live { handle.memberAdd(table, id, accountId, tier) }
    override fun memberList(table: String, id: String): String = live { handle.memberList(table, id) }
    override fun memberRemove(table: String, id: String, accountId: String): ULong =
        live { handle.memberRemove(table, id, accountId) }

    override fun encryptionCall(op: String, argsJson: String): String = live { handle.encryptionCall(op, argsJson) }

    override fun beginUpload(table: String, column: String, kind: String, id: String?, rowJson: String?): NativeUpload {
        val upload = live { handle.beginUpload(table, column, kind, id, rowJson) }
        return object : NativeUpload {
            @Volatile private var transaction: String? = null
            override fun push(bytes: ByteArray): Unit = call { upload.push(bytes) }
            override fun finish(): String = try {
                call { upload.finish() }.also { transaction = upload.transaction() }
            } finally {
                upload.destroy()
            }
            override fun abort(): Unit = try { call { upload.abort() } } finally { upload.destroy() }
            override fun transaction(): String? = transaction
        }
    }
    override fun link(bearer: String): String = live { handle.link(bearer) }
    override fun upsert(table: String, id: String, rowJson: String): String = live { handle.upsert(table, id, rowJson) }
    override fun restore(table: String, id: String, patchJson: String?): String = live { handle.restore(table, id, patchJson) }

    override fun signOut() {
        if (!closed.compareAndSet(false, true)) return
        try {
            call { handle.signOut() }
        } finally {
            root.destroy()
        }
    }

    override fun watch(sync: Boolean, onChange: (String) -> Unit): () -> Unit {
        val listener = object : uniffi.jazz_ffi.StateListener {
            override fun onChange(stateJson: String) = onChange(stateJson)
        }
        val watch = live { if (sync) handle.watchSync(listener) else handle.watchSession(listener) }
        return {
            try {
                watch.cancel()
            } finally {
                watch.destroy()
            }
        }
    }
    override fun editText(table: String, id: String, column: String, editedFrom: String, text: String): Unit =
        live { handle.editText(table, id, column, editedFrom, text) }
    override fun edit(table: String, id: String, patchJson: String?, editsJson: String): Unit =
        live { handle.edit(table, id, patchJson, editsJson) }
    override fun can(table: String, op: String, argsJson: String): Boolean? = live { handle.can(table, op, argsJson) }

    override fun subscribeAt(queryJson: String, tier: String, onDelta: (String) -> Unit, onError: (String, String) -> Unit): () -> Unit =
        listen(onDelta, onError) { handle.subscribeAt(queryJson, tier, it) }

    override fun begin(): NativeTransaction = transaction(live { handle.begin() })

    override fun beginMergeable(): NativeTransaction = transaction(live { handle.beginMergeable() })

    override fun disconnect(): Unit = live { handle.disconnect() }
    override fun reconnect(): Unit = live { handle.reconnect() }

    override fun deleteClientStorage() {
        if (closed.get()) throw JazzException.Closed()
        try {
            call { handle.deleteClientStorage() }
        } catch (e: JazzException.Refused) {
            // Refused (e.g. a delete already under way): nothing was closed here.
            throw e
        } catch (e: Throwable) {
            if (closed.compareAndSet(false, true)) root.destroy()
            throw e
        }
        // Deleted: the core closed the app.
        if (closed.compareAndSet(false, true)) root.destroy()
    }

    override fun watchMutationErrors(onError: (String) -> Unit): () -> Unit {
        val listener = object : uniffi.jazz_ffi.StateListener {
            override fun onChange(stateJson: String) = onError(stateJson)
        }
        val watch = live { handle.watchMutationErrors(listener) }
        return {
            try {
                watch.cancel()
            } finally {
                watch.destroy()
            }
        }
    }

    override fun watchTransfers(onChange: (String) -> Unit): () -> Unit {
        val listener = object : uniffi.jazz_ffi.StateListener {
            override fun onChange(stateJson: String) = onChange(stateJson)
        }
        val watch = live { handle.watchTransfers(listener) }
        return {
            try {
                watch.cancel()
            } finally {
                watch.destroy()
            }
        }
    }

    private fun transaction(tx: uniffi.jazz_ffi.Transaction): NativeTransaction {
        return object : NativeTransaction {
            override fun all(queryJson: String): String = call { tx.all(queryJson) }
            override fun one(queryJson: String): String? = call { tx.one(queryJson) }
            override fun insert(table: String, rowJson: String): String = call { tx.insert(table, rowJson) }
            override fun update(table: String, id: String, patchJson: String): Unit = call { tx.update(table, id, patchJson) }
            override fun delete(table: String, id: String): Unit = call { tx.delete(table, id) }
            override fun upsert(table: String, id: String, rowJson: String): String = call { tx.upsert(table, id, rowJson) }
            override fun restore(table: String, id: String, patchJson: String?): String = call { tx.restore(table, id, patchJson) }
            override fun editText(table: String, id: String, column: String, editedFrom: String, text: String): Unit =
                call { tx.editText(table, id, column, editedFrom, text) }
            override fun edit(table: String, id: String, patchJson: String?, editsJson: String): Unit =
                call { tx.edit(table, id, patchJson, editsJson) }
            override fun commit(tier: String?): Unit = try { call { tx.commit(tier) } } finally { tx.destroy() }
            override fun rollback(): Unit = try { call { tx.rollback() } } finally { tx.destroy() }
        }
    }

    /** Closes the app once; later calls (and a second close) do nothing or throw [JazzException.Closed]. */
    override fun close() {
        if (!closed.compareAndSet(false, true)) return
        try {
            call { root.shutdown() }
        } finally {
            root.destroy()
        }
    }
}
