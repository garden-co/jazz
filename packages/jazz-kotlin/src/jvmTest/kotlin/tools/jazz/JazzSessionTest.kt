package tools.jazz

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNotSame
import kotlin.test.assertNull
import kotlin.test.assertSame
import kotlin.test.assertTrue

/** [JazzSession] over a fake native session: who is signed in, and a client per user that a change replaces. */
class JazzSessionTest {
    /** A native session whose clients are [FakeNative]s, each replaced when the epoch moves on. */
    private class FakeSession(start: String = "ready") : NativeSession {
        @Volatile var status = start
        @Volatile var epoch = 1L
        @Volatile var user: String? = if (start == "ready") DEVICE else null
        @Volatile var closed = false
        var linkBlocks = false
        val linkCancelled = CountDownLatch(1)
        val handed = java.util.Collections.synchronizedList(ArrayList<Native>())
        private val listeners = java.util.Collections.synchronizedList(ArrayList<(String) -> Unit>())
        private val current = ThreadLocal<CountDownLatch?>()

        fun json(): String = buildString {
            append("""{"status":"$status","clientEpoch":$epoch""")
            user?.let { append(""","user":$it""") }
            append("}")
        }

        fun set(status: String, user: String? = this.user, bump: Boolean = false) {
            this.status = status
            this.user = user
            if (bump) epoch++
            val snapshot = json()
            listeners.toList().forEach { it(snapshot) }
        }

        private fun live() {
            if (closed) throw JazzException.Closed()
        }

        override fun snapshot(): String = live().let { json() }

        override fun jazz(): Native {
            live()
            if (status != "ready") throw JazzException.NoUser(status, "no one is signed in")
            val at = epoch
            val native = object : Native by FakeNative() {
                override fun all(queryJson: String): String {
                    if (closed) throw JazzException.Closed()
                    if (epoch != at) throw JazzException.Replaced("the user changed")
                    return "[]"
                }

                override fun close() {}
            }
            handed += native
            return native
        }

        override fun watch(onChange: (String) -> Unit): () -> Unit {
            live()
            listeners += onChange
            onChange(json())
            return { listeners -= onChange }
        }

        override fun refresh() = live()
        override fun createDeviceAccount() = live().also { set("ready", DEVICE, bump = true) }
        override fun restoreDeviceAccount(key: String) = live().also { set("ready", DEVICE, bump = true) }
        override fun reopenDeviceAccount() = live().also { set("ready", DEVICE, bump = true) }
        override fun exportDeviceKey(): String = live().let { "jazz-auth-v1:fake" }

        override fun linkDeviceAccount() {
            live()
            if (linkBlocks) {
                val cancelled = checkNotNull(current.get()) { "called outside its call" }
                check(cancelled.await(10, TimeUnit.SECONDS)) { "never cancelled" }
                linkCancelled.countDown()
                throw CancellationException("cut short")
            }
            set("transitioning")
            set("ready", BACKEND, bump = true)
        }

        override fun signOut() = live().also { set("signed-out", null, bump = true) }
        override fun retry() = live()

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

                override fun cancel() = cancelled.countDown()
            }
        }

        override fun close() {
            if (closed) return
            set("closed")
            closed = true
            listeners.toList().forEach { it("""{"kind":"closed","message":"the app is closed"}""") }
            listeners.clear()
        }
    }

    companion object {
        const val ACCOUNT = "00000000-0000-0000-0000-00000000c0de"
        val DEVICE = """{"account":"$ACCOUNT","issuer":"urn:jazz:local-first","subject":"$ACCOUNT","claims":{},"kind":"device"}"""
        val BACKEND = """{"account":"$ACCOUNT","issuer":"jazz:backend","subject":"synthetic-user","claims":{},"kind":"backend"}"""
    }

    private var configs = ArrayList<String>()
    private var tokens: ((String) -> String?)? = null

    private suspend fun open(
        native: FakeSession,
        config: JazzConfig = JazzConfig(appId = "a", serverUrl = "http://jazz.invalid"),
        start: JazzSession.Start? = null,
        linkGuest: Boolean = true,
    ): JazzSession {
        Jazz.opener = object : Native.Opener {
            override fun open(configJson: String): Native = error("not a session")
            override fun openSession(configJson: String, tokens: ((String) -> String?)?): NativeSession {
                configs += configJson
                this@JazzSessionTest.tokens = tokens
                return native
            }
        }
        return JazzSession.open("{}", config, start, linkGuest)
    }

    private val query = Items.where(Items.title eq "x")

    @Test
    fun a_link_replaces_the_device_accounts_client_with_the_linked_users(): Unit = runBlocking {
        val native = FakeSession()
        val session = open(native)
        val device = session.client()
        assertSame(device, session.client(), "the same client until the user changes")
        assertEquals("device", session.snapshot().user?.kind)
        val clients = async(Dispatchers.Default) { session.clients.filterNotNull().first { it !== device } }
        // Collecting first: the flow gives the device's client, then the linked user's.
        delay(100)

        session.linkDeviceAccount()

        val linked = session.client()
        assertNotSame(device, linked)
        assertSame(linked, withTimeout(5_000) { clients.await() })
        val snapshot = session.snapshot()
        assertEquals(SessionSnapshot.Status.Ready, snapshot.status)
        assertEquals("backend", snapshot.user?.kind)
        assertEquals("synthetic-user", snapshot.user?.subject)
        assertEquals(ACCOUNT, snapshot.user?.account)
        assertEquals(emptyList(), linked.all(query))
        // Replaced for good: every call, not just the first.
        repeat(2) { assertFailsWith<JazzException.Replaced> { device.all(query) } }
        session.closeAndWait()
    }

    @Test
    fun clients_gives_null_once_signed_out_and_client_says_no_user(): Unit = runBlocking {
        val native = FakeSession()
        val session = open(native)
        val seen = async(Dispatchers.Default) { session.clients.toList() }
        val first = session.client()
        delay(100)
        session.signOut()
        val noUser = assertFailsWith<JazzException.NoUser> { session.client() }
        assertEquals("signed-out", noUser.status)
        assertFailsWith<JazzException.Replaced> { first.all(query) }
        session.createDeviceAccount()
        val again = session.client()
        delay(100)
        session.closeAndWait()
        // It completes once the session closes, the closed session's client gone.
        val given = withTimeout(5_000) { seen.await() }
        assertEquals(listOf(first, null, again, null), given)
    }

    @Test
    fun client_waits_while_the_session_switches_users(): Unit = runBlocking {
        val native = FakeSession()
        native.set("transitioning")
        val session = open(native)
        val waiting = async(Dispatchers.Default) { session.client() }
        delay(200)
        assertTrue(waiting.isActive, "client() returned while the session was switching")
        native.set("ready", BACKEND, bump = true)
        val client = withTimeout(5_000) { waiting.await() }
        assertEquals(emptyList(), client.all(query))
        session.closeAndWait()
    }

    @Test
    fun cancelling_a_session_operation_cuts_it_short(): Unit = runBlocking {
        val native = FakeSession().apply { linkBlocks = true }
        val session = open(native)
        val linking = launch(Dispatchers.Default) { session.linkDeviceAccount() }
        delay(100)
        val started = System.nanoTime()
        linking.cancel()
        linking.join()
        assertTrue(native.linkCancelled.await(2, TimeUnit.SECONDS), "the native link wasn't cut short")
        assertTrue((System.nanoTime() - started) / 1_000_000 < 2_000)
        assertTrue(linking.isCancelled)
        session.closeAndWait()
    }

    @Test
    fun a_closed_session_ends_its_flows_and_refuses_calls(): Unit = runBlocking {
        val native = FakeSession()
        val session = open(native)
        val client = session.client()
        val snapshots = async(Dispatchers.Default) { session.snapshots.toList() }
        delay(100)
        session.close()
        session.close()
        session.closeAndWait()
        assertEquals(SessionSnapshot.Status.Closed, withTimeout(5_000) { snapshots.await() }.last().status)
        assertFailsWith<JazzException.Closed> { session.snapshot() }
        assertFailsWith<JazzException.Closed> { session.client() }
        assertFailsWith<JazzException.Closed> { session.signOut() }
        assertFailsWith<JazzException.Closed> { client.all(query) }
        assertFailsWith<JazzException.Closed> { session.clients.toList() }
    }

    @Test
    fun a_sessions_client_leaves_signing_in_and_out_to_the_session(): Unit = runBlocking {
        val session = open(FakeSession())
        val client = session.client()
        assertFailsWith<JazzException.NotSupported> { client.signOut() }
        assertFailsWith<JazzException.NotSupported> { client.link("token") }
        assertFailsWith<JazzException.Refused> { client.deleteClientStorage() }
        // Both still usable.
        assertEquals(emptyList(), client.all(query))
        assertEquals(SessionSnapshot.Status.Ready, session.snapshot().status)
        session.closeAndWait()
    }

    @Test
    fun the_session_config_carries_start_and_link_guest_and_the_bearer(): Unit = runBlocking {
        val asked = ArrayList<TokenReason>()
        val bearer = JazzAuth.Bearer { asked += it; "token-synthetic" }
        open(FakeSession(), JazzConfig(appId = "a", serverUrl = "http://jazz.invalid", auth = bearer)).closeAndWait()
        open(FakeSession(), start = JazzSession.Start.SignedOut, linkGuest = false).closeAndWait()
        open(FakeSession()).closeAndWait()
        val (withBearer, signedOut, plain) = configs.map { jazzJson.parseToJsonElement(it).jsonObject }
        assertEquals("backend", withBearer["initial"]!!.jsonPrimitive.content)
        assertEquals("true", withBearer["auth"]!!.jsonObject["bearer"]!!.jsonPrimitive.content)
        assertEquals("signed-out", signedOut["initial"]!!.jsonPrimitive.content)
        assertEquals("false", signedOut["linkGuest"]!!.jsonPrimitive.content)
        assertEquals("device", plain["initial"]!!.jsonPrimitive.content)
        assertNull(plain["auth"])
        assertNull(tokens)
    }

    @Test
    fun a_session_keeps_its_own_device_key(): Unit = runBlocking {
        val thrown = runCatching {
            open(FakeSession(), JazzConfig(appId = "a", serverUrl = "http://jazz.invalid", auth = JazzAuth.DeviceAccount("jazz-auth-v1:x")))
        }.exceptionOrNull()
        assertIs<JazzException.Refused>(thrown)
        assertEquals(emptyList(), configs)
    }

    @Test
    fun snapshots_parse_errors_and_recovery() {
        val snapshot = SessionSnapshot.parse(
            """{"status":"error","user":null,"clientEpoch":7,"error":{"kind":"server","message":"down"},"recovery":"session"}""",
        )
        assertEquals(
            SessionSnapshot(SessionSnapshot.Status.Error, null, 7, SessionSnapshot.Failure("server", "down"), SessionSnapshot.Recovery.Session),
            snapshot,
        )
        assertEquals(SessionSnapshot.Status.SignedOut, SessionSnapshot.parse("""{"status":"signed-out","clientEpoch":0}""").status)
    }
}
