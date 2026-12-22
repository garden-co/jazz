// The session ops, on a jazz-kotlin that has JazzSession.
package lifecycle

import java.util.concurrent.ConcurrentHashMap
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.put
import tools.jazz.Jazz
import tools.jazz.JazzAuth
import tools.jazz.JazzConfig
import tools.jazz.JazzSession
import tools.jazz.Storage

private class Token(@Volatile var value: String)

private val sessions = ConcurrentHashMap<String, Pair<JazzSession, Token>>()

private fun JsonObject.text(name: String): String = (this[name] as? JsonPrimitive)?.contentOrNull ?: ""

/** Performs a session op; `keep` names the signed-in user's client. */
internal suspend fun performSession(op: String, r: JsonObject, keep: (String, Jazz) -> Unit): JsonElement {
    val h = r.text("h")
    fun held() = sessions[h] ?: throw Bad("no session")
    when (op) {
        "sopen" -> {
            val token = Token(r.text("token"))
            val start = when (r.text("start")) {
                "device" -> JazzSession.Start.Device
                "signed-out" -> JazzSession.Start.SignedOut
                else -> JazzSession.Start.Backend
            }
            val config = JazzConfig(
                appId = r.text("app"),
                serverUrl = r.text("url"),
                storage = Storage.Persistent,
                dataDir = r.text("dir"),
                auth = JazzAuth.Bearer { token.value.ifEmpty { null } },
            )
            sessions[h] = JazzSession.open(jazzapp.APP, config, start) to token
        }
        "stoken" -> held().second.value = r.text("token")
        "ssnap" -> {
            val snapshot = held().first.snapshot()
            // The public enum's names, as the wire has them: SignedOut is signed-out.
            val status = snapshot.status.name.replace(Regex("(?<=[a-z])(?=[A-Z])"), "-").lowercase()
            return buildJsonObject {
                put("status", status)
                put("clientEpoch", snapshot.clientEpoch)
                put("error", snapshot.error?.let { buildJsonObject { put("kind", it.kind); put("message", it.message) } } ?: JsonNull)
            }
        }
        "sjazz" -> keep(r.text("as"), held().first.client())
        "screate" -> held().first.createDeviceAccount()
        "sreopen" -> held().first.reopenDeviceAccount()
        "srefresh" -> held().first.refresh()
        "ssignout" -> held().first.signOut()
        // close() returns at once; an app that reopens the directory waits for the teardown.
        "sclose" -> held().first.closeAndWait()
        else -> throw Unsupported(op)
    }
    return JsonNull
}
