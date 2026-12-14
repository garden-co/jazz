package tools.jazz

import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class AsOfTest {
    @Serializable
    private data class Show(val id: String, val venue: String)

    @Test
    fun reads_the_show_before_its_edit() = runBlocking {
        val raw = System.getenv("JAZZ_AS_OF_TEST_FIXTURE") ?: return@runBlocking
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
