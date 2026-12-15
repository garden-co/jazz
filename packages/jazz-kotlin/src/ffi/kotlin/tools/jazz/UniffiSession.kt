package tools.jazz

import tools.jazz.UniffiNative.Companion.call
import uniffi.jazz_ffi.Session

/** [NativeSession] over the Kotlin bindings uniffi-bindgen generates for jazz-ffi's `Session`. */
public class UniffiSession private constructor(private val root: Session) : NativeSession {
    private val closed = java.util.concurrent.atomic.AtomicBoolean(false)

    /** The view a [NativeCall] runs this thread's operations through. */
    private val view = ThreadLocal<Session?>()

    /** Operations go through the current call's view, if any: it shares the session. */
    private val session: Session get() = view.get() ?: root

    public companion object {
        @JvmStatic
        public fun open(configJson: String, tokens: ((String) -> String?)?): NativeSession =
            UniffiSession(call { Session.open(configJson, tokens?.let(UniffiNative::tokenProvider)) })
    }

    /** [block] on the session, or [JazzException.Closed] once [close] ran. */
    private inline fun <T> live(block: () -> T): T {
        if (closed.get()) throw JazzException.Closed()
        return call(block)
    }

    override fun newCall(): NativeCall = object : NativeCall {
        private val lock = Any()
        private var cancelled = false
        private var control: uniffi.jazz_ffi.CallControl? = null

        override fun <T> run(block: () -> T): T {
            val made = uniffi.jazz_ffi.CallControl(null)
            synchronized(lock) {
                control = made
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

    override fun snapshot(): String = live { session.snapshot() }
    override fun jazz(): Native = UniffiNative(live { session.jazz() })
    override fun refresh(): Unit = live { session.refresh() }
    override fun createDeviceAccount(): Unit = live { session.createDeviceAccount() }
    override fun restoreDeviceAccount(key: String): Unit = live { session.restoreDeviceAccount(key) }
    override fun reopenDeviceAccount(): Unit = live { session.reopenDeviceAccount() }
    override fun linkDeviceAccount(): Unit = live { session.linkDeviceAccount() }
    override fun exportDeviceKey(): String = live { session.exportDeviceKey() }
    override fun signOut(): Unit = live { session.signOut() }
    override fun retry(): Unit = live { session.retry() }

    override fun watch(onChange: (String) -> Unit): () -> Unit {
        val listener = object : uniffi.jazz_ffi.StateListener {
            override fun onChange(stateJson: String) = onChange(stateJson)
        }
        val watch = live { session.watch(listener) }
        return {
            try {
                watch.cancel()
            } finally {
                watch.destroy()
            }
        }
    }

    /** Closes the session once; later calls throw [JazzException.Closed]. */
    override fun close() {
        if (!closed.compareAndSet(false, true)) return
        try {
            call { root.shutdown() }
        } finally {
            root.destroy()
        }
    }
}
