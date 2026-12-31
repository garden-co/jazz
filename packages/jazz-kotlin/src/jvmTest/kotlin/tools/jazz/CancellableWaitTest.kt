package tools.jazz

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue

/**
 * A cancelled caller (or `withTimeout`) cuts its native call short through
 * [Native.newCall]: the wait ends at once instead of when the server answers.
 */
class CancellableWaitTest {
    /** A native core whose waits last until their call is cancelled. */
    private class Waiting(private val queued: Boolean = false) : Native by FakeNative() {
        @Volatile var cancels = 0
        private val current = ThreadLocal<CountDownLatch?>()

        override fun newCall(): NativeCall {
            val cancelled = CountDownLatch(1)
            return object : NativeCall {
                override fun <T> run(block: () -> T): T {
                    current.set(cancelled)
                    try {
                        return block()
                    } finally {
                        current.remove()
                    }
                }

                override fun cancel() {
                    cancels++
                    cancelled.countDown()
                }
            }
        }

        private fun waitForCancel(): Nothing {
            val cancelled = checkNotNull(current.get()) { "called outside its call" }
            check(cancelled.await(10, TimeUnit.SECONDS)) { "never cancelled" }
            throw if (queued) JazzException.StillQueued("committed locally") else CancellationException("cut short")
        }

        override fun waitForSync(tier: String): Unit = waitForCancel()

        override fun insertAt(table: String, rowJson: String, tier: String): String = waitForCancel()

        val ended = java.util.Collections.synchronizedList(ArrayList<String>())

        /** Its upsert stages the row, then waits to read it back. */
        override fun begin(): NativeTransaction = object : NativeTransaction {
            override fun all(queryJson: String): String = "[]"
            override fun one(queryJson: String): String? = null
            override fun insert(table: String, rowJson: String): String = error("not used")
            override fun update(table: String, id: String, patchJson: String) = error("not used")
            override fun delete(table: String, id: String) = error("not used")
            override fun upsert(table: String, id: String, rowJson: String): String = waitForCancel()
            override fun commit(tier: String?) { ended += "commit" }
            override fun rollback() { ended += "rollback" }
        }
    }

    private suspend fun open(native: Native): Jazz {
        Jazz.opener = Native.Opener { native }
        return Jazz.open("{}", JazzConfig())
    }

    private fun elapsedMs(since: Long) = (System.nanoTime() - since) / 1_000_000

    @Test
    fun with_timeout_ends_a_wait(): Unit = runBlocking {
        val native = Waiting()
        val jazz = open(native)
        val started = System.nanoTime()
        val thrown = runCatching { withTimeout(200) { jazz.waitForSync() } }.exceptionOrNull()
        assertIs<TimeoutCancellationException>(thrown)
        assertTrue(elapsedMs(started) < 2_000, "returned after ${elapsedMs(started)} ms")
        assertEquals(1, native.cancels)
    }

    @Test
    fun cancelling_ends_a_wait(): Unit = runBlocking {
        val native = Waiting()
        val jazz = open(native)
        val caller = launch(Dispatchers.Default) { jazz.waitForSync() }
        delay(100)
        val started = System.nanoTime()
        caller.cancel()
        caller.join()
        assertTrue(elapsedMs(started) < 2_000, "returned after ${elapsedMs(started)} ms")
        assertTrue(caller.isCancelled)
        assertEquals(1, native.cancels)
    }

    @Test
    fun a_write_cut_short_after_it_committed_locally_says_it_is_still_queued(): Unit = runBlocking {
        val jazz = open(Waiting(queued = true))
        val thrown = runCatching {
            withTimeout(200) { jazz.insert(Items, ItemInsert("t", 1.0, ItemKind.C), WriteTier.Global) }
        }.exceptionOrNull()
        // Not the timeout: the write may still reach the server, so don't retry it.
        assertIs<JazzException.StillQueued>(thrown)
        // The timeout is its cause (kotlinx's stack-trace recovery may wrap it in a copy first).
        assertTrue(generateSequence(thrown.cause) { it.cause }.any { it is TimeoutCancellationException }, "${thrown.cause}")
        // Nor does withTimeoutOrNull turn it into null.
        val orNull = runCatching {
            kotlinx.coroutines.withTimeoutOrNull(200) { jazz.insert(Items, ItemInsert("t", 1.0, ItemKind.C), WriteTier.Global) }
        }.exceptionOrNull()
        assertIs<JazzException.StillQueued>(orNull)
    }

    /** Inside a transaction the write is only staged, and the rollback discards it: nothing is still queued. */
    @Test
    fun a_staged_write_cut_short_in_a_transaction_is_a_plain_cancellation(): Unit = runBlocking {
        val native = Waiting(queued = true)
        val jazz = open(native)
        val item = ItemInsert("t", 1.0, ItemKind.C)
        val timedOut = runCatching {
            withTimeout(200) { jazz.transaction(serializable = true) { it.upsert(Items, "a", item) } }
        }.exceptionOrNull()
        assertIs<TimeoutCancellationException>(timedOut)
        assertEquals(listOf("rollback"), native.ended.toList())

        var thrown: Throwable? = null
        val caller = launch(Dispatchers.Default) {
            try {
                jazz.transaction(serializable = true) { it.upsert(Items, "a", item) }
            } catch (e: Throwable) {
                thrown = e
                throw e
            }
        }
        delay(200)
        caller.cancel()
        caller.join()
        assertIs<CancellationException>(thrown)
        assertEquals(listOf("rollback", "rollback"), native.ended.toList())
        assertEquals(2, native.cancels)
    }

    /** A write of the app itself isn't part of the transaction around it: the rollback doesn't undo it. */
    @Test
    fun an_app_write_cut_short_inside_a_transaction_is_still_queued(): Unit = runBlocking {
        val native = Waiting(queued = true)
        val jazz = open(native)
        val thrown = runCatching {
            withTimeout(200) {
                jazz.transaction(serializable = true) { jazz.insert(Items, ItemInsert("t", 1.0, ItemKind.C), WriteTier.Global) }
            }
        }.exceptionOrNull()
        assertIs<JazzException.StillQueued>(thrown)
        assertEquals(listOf("rollback"), native.ended.toList())
    }

    /** Nobody cancelled the caller: what the native core reports stands. */
    @Test
    fun a_staged_write_reported_queued_without_a_cancellation_says_so(): Unit = runBlocking {
        val staged = object : NativeTransaction by Waiting().begin() {
            override fun upsert(table: String, id: String, rowJson: String): String = throw JazzException.StillQueued("staged")
        }
        val jazz = open(object : Native by FakeNative() {
            override fun begin(): NativeTransaction = staged
        })
        assertFailsWith<JazzException.StillQueued> {
            jazz.transaction(serializable = true) { it.upsert(Items, "a", ItemInsert("t", 1.0, ItemKind.C)) }
        }
    }

    @Test
    fun a_call_nobody_cancels_isnt_cut_short(): Unit = runBlocking {
        val native = Waiting()
        val jazz = open(native)
        assertEquals(emptyList(), jazz.all(Items.where(Items.title eq "x")))
        assertEquals(0, native.cancels)
    }
}
