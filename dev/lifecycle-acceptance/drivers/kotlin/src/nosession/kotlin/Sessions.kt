// The installed jazz-kotlin has no JazzSession: the session ops are unsupported.
package lifecycle

import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import tools.jazz.Jazz

internal suspend fun performSession(op: String, r: JsonObject, keep: (String, Jazz) -> Unit): JsonElement = throw Unsupported(op)
