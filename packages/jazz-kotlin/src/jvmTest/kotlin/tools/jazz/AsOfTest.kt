package tools.jazz

import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import java.io.File
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class AsOfTest {
    @Serializable
    private data class Show(val id: String, val venue: String)

    /**
     * Run by dev/gates/as-of/kotlin.sh with JAZZ_AS_OF_TEST_FIXTURE: a show
     * Alice moved from Main Hall to Annex on a live server, and a time before
     * the edit. Without the fixture it returns early, so the gate also sets
     * JAZZ_AS_OF_TEST_PROOF and checks this test wrote it: the file is
     * written only after both reads returned the rows they should. The
     * explicit Unit keeps it a test: JUnit skips a method that returns
     * anything else, such as the Unit? of a last `?.let`.
     */
    @Test
    fun reads_the_show_before_its_edit(): Unit = runBlocking {
        val proof = System.getenv("JAZZ_AS_OF_TEST_PROOF")
        val raw = System.getenv("JAZZ_AS_OF_TEST_FIXTURE")
        if (raw == null) {
            check(proof == null) { "JAZZ_AS_OF_TEST_PROOF is set without JAZZ_AS_OF_TEST_FIXTURE" }
            return@runBlocking
        }
        withTimeout(20_000) {
            val fixture = jazzJson.parseToJsonElement(raw).jsonObject
            val config = JazzConfig(
                appId = fixture.text("appId"),
                serverUrl = fixture.text("serverUrl"),
                auth = JazzAuth.DeviceAccount(fixture.text("deviceKey")),
                storage = Storage.Memory,
            )
            val before = fixture.getValue("before").jsonPrimitive.long
            Jazz(platformOpener().open(config.toJson(fixture.text("app")))).use { db ->
                val show = Show(fixture.text("id"), "Main Hall")
                val query = Query("shows", Show.serializer())
                assertEquals(AsOfRows(listOf(show), before), db.allAsOf(query, before))
                assertEquals(AsOfRow(show, before), db.oneAsOf(query, before))
                // The same query later answers with the edit: the read above
                // was of the past, not of the latest state.
                val latest = db.allAsOf(query, before + 60_000)
                assertEquals(listOf(show.copy(venue = "Annex")), latest.rows)
                assertTrue(latest.asOf in (before + 1) until (before + 60_000), "asOf ${latest.asOf}")
                if (proof != null) File(proof).writeText("${show.id} ${before} ${show.venue} -> ${latest.rows.single().venue}\n")
            }
        }
    }

    @Test
    fun historical_read_needs_the_server() = runBlocking {
        if (runCatching { Class.forName("tools.jazz.UniffiNative", false, javaClass.classLoader) }.isFailure) {
            return@runBlocking
        }
        val app = """{"format":1,"tables":{"shows":{"columns":{"venue":"string"}}}}"""
        Jazz(platformOpener().open(JazzConfig().toJson(app))).use { db ->
            val error = assertFailsWith<JazzException.Refused> { db.allAsOf(Query("shows", Show.serializer()), 0) }
            assertTrue(error.message.orEmpty().contains("historical_read_requires_server"))
        }
    }

    private fun JsonObject.text(name: String): String = getValue(name).jsonPrimitive.content
}
