// The installed jazz-kotlin has no historical reads: the as-of ops are unsupported.
package lifecycle

import kotlinx.serialization.json.JsonElement
import tools.jazz.Jazz

internal suspend fun updateTitle(jazz: Jazz, row: String, title: String, global: Boolean): Unit = throw Unsupported("update")

internal suspend fun readAsOf(jazz: Jazz, at: Long): JsonElement = throw Unsupported("readasof")
