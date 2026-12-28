package tools.jazz

import kotlin.jvm.JvmStatic
import kotlinx.serialization.Serializable
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.boolean
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put

// End-to-end encryption for an app that declares it. A device keeps its keys
// in a private store the app supplies ([JazzEncryption.store]): Jazz ships
// none. On Android, the Android Keystore protects the secret that protects it.

/** One document of a [PrivateStore], with its revision. */
public class StoredDocument(public val bytes: ByteArray, public val revision: Long)

/** A private-store revision or incarnation mismatch. */
public sealed class PrivateStoreException(message: String) : Exception(message) {
    /** The document's revision is not the one expected. */
    public class Conflict : PrivateStoreException("the private store's document changed")

    /** The scope is not of the incarnation given: it was deleted since. */
    public class Wiped : PrivateStoreException("the private store's scope was wiped")
}

/**
 * Where a device keeps its encryption keys. It is called on the client's
 * thread, one request at a time, so answer quickly. Revisions and
 * incarnations are unsigned 64-bit numbers: use [java.lang.Long]'s unsigned
 * methods if you compare them.
 */
public interface PrivateStore {
    /** The incarnation of [scope], creating the scope with a new random, non-zero one if there is none. */
    public fun openScope(scope: String): Long

    /** The document, or `null` if there is none. */
    public fun load(scope: String, doc: String): StoredDocument?

    /**
     * Reads all documents and their revisions in one snapshot. Throws
     * [PrivateStoreException.Wiped] if the scope is absent or its incarnation changed.
     */
    public fun loadAll(scope: String, incarnation: Long): Map<String, StoredDocument>

    /**
     * Replaces the document if the scope is still of [incarnation] and the document's
     * revision is still [expected] (`null`: it must not exist), atomically, and returns the
     * new revision. Otherwise throws [PrivateStoreException.Wiped] or
     * [PrivateStoreException.Conflict] and writes nothing.
     */
    public fun save(scope: String, incarnation: Long, doc: String, bytes: ByteArray, expected: Long?): Long

    /** The names of the scope's documents. */
    public fun list(scope: String): List<String>

    /** Removes the scope and every document in it: its incarnation first, then its documents. */
    public fun delete(scope: String)

    /**
     * Protects a secret at rest (encrypts it with a key the platform keeps); [unprotect] recovers it.
     * Jazz zeroes the secret it passes to [protect] once it returns, and the array [unprotect] returns
     * once it has read it: keep neither (return a copy from [unprotect] if you keep the secret).
     */
    public fun protect(secret: ByteArray): ByteArray

    public fun unprotect(blob: ByteArray): ByteArray
}

/** What an app that declares end-to-end encryption opens with ([JazzConfig.encryption]). */
public data class JazzEncryption(
    /** This device's private store. */
    val store: PrivateStore,
    /** The deployment's environment: the same for every client of it. */
    val environment: String = "dev",
    /** Add the signed-in creator to each new space. */
    val addCreatorAsMember: Boolean = true,
)

/** A device of the account: active (`status` `active`), or waiting for approval (`waiting`). */
@Serializable
public data class Device(
    val id: String,
    val status: String,
    /** Whether this device has published a request to be removed. */
    val removalRequested: Boolean = false,
)

/** A row granting an account membership in a space. */
@Serializable
public data class SpaceMember(val id: String, val scopeId: String, val identifier: String, val accountId: String)

/** A space a delivery pass failed over: its scope (table identity) and row. */
@Serializable
public data class DeliverySpace(val scopeId: String, val id: String)

/** A space whose delivery pass failed, and why: `"<code>: <message>"`. */
@Serializable
public data class DeliveryFailure(val space: DeliverySpace, val reason: String)

/**
 * The deliveries written and the spaces whose delivery failed in one pass, each
 * failed space in [failures] with its reason.
 */
@Serializable
public data class KeyDeliveryResult(
    val delivered: Long,
    val failed: Long,
    val failures: List<DeliveryFailure> = emptyList(),
)

/** A row a waiting write writes. */
@Serializable
public data class WaitingRow(val table: String, val id: String)

/**
 * What a waiting write waits for: `space-key` with the [space], `earlier-write` (a waiting write
 * it builds on), or `unknown-key` (a key this device no longer holds).
 */
@Serializable
public data class WaitingFor(val type: String, val space: DeliverySpace? = null)

/**
 * A write to encrypted columns that Jazz keeps on this device until the space's key is settled, or
 * a write that builds on one. The app shows it like any other local write; no one else has it yet.
 * [id] names it for [Encryption.discardWaitingWrite].
 */
@Serializable
public data class WaitingWrite(val id: String, val rows: List<WaitingRow>, val waitsFor: WaitingFor)

/**
 * How saving merged values of encrypted text columns is going on a device
 * ([Encryption.mergeResolutionMetrics]). Every device that reads an encrypted text cell edited on
 * two devices at once computes the merge; one device that may update the row saves it.
 */
@Serializable
public data class MergeResolutionMetrics(
    /** Merges this device computed that no device has saved yet, as far as it knows. */
    val unresolved: Long,
    /** How long ago this device first saw the oldest of them, in milliseconds; `null` when none. */
    val oldestUnresolvedMs: Long? = null,
    /** Merged values this device sent whose outcome it doesn't know yet. */
    val inFlight: Long,
    /** Merges of this device's own edits that it saved right after writing. */
    val resolvedByWriter: Long,
    /** Merges this device saved because it wrote the row again. */
    val resolvedByWrite: Long,
    /** Merges this device saved for another device, after a live query had them unsaved for a while. */
    val resolvedByFallback: Long,
    /** Merges another device saved first, which this device took instead. */
    val adopted: Long,
    /** Merges retried after the server found their inputs stale. */
    val retried: Long,
    /** Merges the server refused for another reason; not tried again. */
    val refused: Long,
)

/**
 * The app's end-to-end encryption ([Jazz.encryption]): this device's account, its
 * other devices, its recovery and its keys. Every call fails with
 * [JazzException.Refused] for an app that declares none.
 */
public class Encryption internal constructor(
    private val native: Native,
    private val blocking: suspend (() -> String) -> String,
) {
    public companion object {
        /** The code of an encryption failure (`approval-code-mismatch`, `no-challenge`, ...), or `null`. */
        @JvmStatic
        public fun codeOf(error: Throwable): String? = (error as? JazzException)?.encryptionCode
    }

    /** One of the runtime's operations by name (see the README), with its result as JSON. */
    public suspend fun call(op: String, args: JsonObject = JsonObject(emptyMap())): JsonElement =
        jazzJson.parseToJsonElement(blocking { native.encryptionCall(op, args.toString()) })

    /**
     * Verifies the account and enrols or recovers this device, waiting up to [timeoutMs]:
     * `active`, `awaiting-approval` or `reenrolled`.
     */
    public suspend fun ready(timeoutMs: Long = 30_000): String {
        // A negative timeout would be read as an unsigned number, a wait of centuries.
        if (timeoutMs < 0) throw JazzException.Refused("the readiness timeout must not be negative")
        return call("waitUntilReady", buildJsonObject { put("timeoutMs", timeoutMs) }).jsonPrimitive.content
    }

    /** What the runtime's loop is doing now, as JSON (`status`, `error`, `stage`). */
    public suspend fun state(): JsonObject = call("state").jsonObject

    /**
     * The reports waiting (`type`: `unreadable`, `missing-key`, `challenged`, `ready-failed`,
     * `merge-fallback`, `merge-mismatch`, `merge-resolution-refused`, ...).
     */
    public suspend fun reports(): List<JsonObject> = call("reports").jsonArray.map { it.jsonObject }

    /**
     * How saving merged values of encrypted text columns is going on this device since it
     * opened. Memory only: it never waits for the runtime.
     */
    public suspend fun mergeResolutionMetrics(): MergeResolutionMetrics =
        jazzJson.decodeFromJsonElement(MergeResolutionMetrics.serializer(), call("mergeResolutionMetrics"))

    private suspend fun text(op: String, args: JsonObject = JsonObject(emptyMap())): String? =
        (call(op, args) as? JsonPrimitive)?.contentOrNull

    /** This installation's device ID. */
    public suspend fun deviceId(): String = text("deviceId").orEmpty()

    /** The account's devices. */
    public suspend fun devices(): List<Device> =
        jazzJson.decodeFromJsonElement(ListSerializer(Device.serializer()), call("devices"))

    /**
     * Starts approving a waiting device (on an approved one); [approvalCode] then [approve]
     * finish it once the user confirmed both devices show the same code ([answer] is the
     * new device's).
     */
    public suspend fun challenge(deviceId: String) {
        call("challenge", buildJsonObject { put("deviceId", deviceId) })
    }

    /** On the new device, once challenged: the code to show. */
    public suspend fun answer(): String = text("answer").orEmpty()

    /** On the approving device: the code to compare, `null` until the new device answered. */
    public suspend fun approvalCode(deviceId: String): String? = text("approvalCode", buildJsonObject { put("deviceId", deviceId) })

    /** Approves the device if [code] is the one [approvalCode] gave. */
    public suspend fun approve(deviceId: String, code: String) {
        call("approve", buildJsonObject { put("deviceId", deviceId); put("code", code) })
    }

    /**
     * Admits an account to a space and returns its membership row, as an insert would. If the
     * account is already a member, returns that member's existing row and writes nothing.
     */
    public suspend fun addMember(table: String, id: String, accountId: String, tier: WriteTier? = null): SpaceMember =
        jazzJson.decodeFromString(blocking { native.memberAdd(table, id, accountId, tier?.wire) })

    /** Lists the space's membership rows visible to the caller. */
    public suspend fun listMembers(table: String, id: String): List<SpaceMember> =
        jazzJson.decodeFromString(blocking { native.memberList(table, id) })

    /** Removes the account's visible membership rows. Returns the number the authority accepted. */
    public suspend fun removeMember(table: String, id: String, accountId: String): ULong =
        blocking { native.memberRemove(table, id, accountId).toString() }.toULong()

    /** Removes a device and rotates the account. */
    public suspend fun removeDevice(deviceId: String) {
        call("remove", buildJsonObject { put("deviceId", deviceId) })
    }

    /**
     * Runs a delivery pass for new members, newly approved devices and rotated spaces.
     * Check the result's [KeyDeliveryResult.failed] count for failures within the pass,
     * and [KeyDeliveryResult.failures] for each failed space and its reason.
     */
    public suspend fun keysDeliver(): KeyDeliveryResult =
        jazzJson.decodeFromJsonElement(KeyDeliveryResult.serializer(), call("keysDeliver"))

    /** Rotates the key of the space row [id] of [table]. */
    public suspend fun keysRotate(table: String, id: String) {
        call("keysRotate", buildJsonObject { put("table", table); put("id", id) })
    }

    /**
     * The writes this device keeps until a space's key is settled, oldest first. After a restart,
     * they are listed once the device is connected.
     */
    public suspend fun waitingWrites(): List<WaitingWrite> =
        jazzJson.decodeFromJsonElement(ListSerializer(WaitingWrite.serializer()), call("waitingWrites"))

    /**
     * Takes back a waiting write and those that build on it: their rows go back to what they were,
     * for good, and no one else ever sees them. `false` if it no longer waits or may already have
     * been sent, and then nothing is taken back.
     */
    public suspend fun discardWaitingWrite(id: String): Boolean =
        call("discardWaitingWrite", buildJsonObject { put("id", id) }).jsonPrimitive.boolean

    /**
     * A new recovery phrase (24 words) to keep. It registers nothing: [recoveryRegister] does.
     * Only for an account the app signs in itself (a device account's recovery is its account key).
     */
    public suspend fun recoveryCreate(): String =
        (call("recoveryCreate") as? JsonObject)?.get("phrase")?.jsonPrimitive?.contentOrNull.orEmpty()

    /** Registers the recovery root [phrase] gives, from a device that is active. */
    public suspend fun recoveryRegister(phrase: String) {
        call("recoveryRegister", buildJsonObject { put("phrase", phrase) })
    }

    /** Approves this new device with [phrase]: its status. */
    public suspend fun recoveryRestore(phrase: String): String =
        text("recoveryRestore", buildJsonObject { put("phrase", phrase) }).orEmpty()
}
