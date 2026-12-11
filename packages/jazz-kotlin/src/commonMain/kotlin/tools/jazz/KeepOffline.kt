package tools.jazz

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.long

/** Names what [Jazz.keepOffline] keeps. Stable across restarts. */
public data class KeepId(val value: Long)

/** One keep, as [Jazz.keptOffline] lists it. */
public data class Kept(val id: KeepId, val table: String, val columns: List<String>) {
    internal companion object {
        fun parseList(json: String): List<Kept> =
            (jazzJson.parseToJsonElement(json) as JsonArray).map { element ->
                val o = element.jsonObject
                Kept(
                    KeepId(o["id"]!!.jsonPrimitive.long),
                    o["table"]!!.jsonPrimitive.content,
                    o["columns"]!!.jsonArray.map { it.jsonPrimitive.content },
                )
            }
    }
}
