// The as-of ops, built only when the installed jazz-kotlin has historical reads (build/kotlin.mjs).
package lifecycle

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import tools.jazz.Jazz
import tools.jazz.WriteTier

internal suspend fun updateTitle(jazz: Jazz, row: String, title: String, global: Boolean) {
    jazz.update(jazzapp.Notes, row, if (global) WriteTier.Global else null) { title(title) }
}

internal suspend fun readAsOf(jazz: Jazz, at: Long): JsonElement {
    val read = jazz.allAsOf(jazzapp.Notes.query(), at)
    return buildJsonObject {
        put("titles", JsonArray(read.rows.map { it.title }.sorted().map(::JsonPrimitive)))
        put("asOf", read.asOf)
    }
}
