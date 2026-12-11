package tools.jazz

import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.longOrNull

/** How far a transfer of large values has got, coarsely. */
public enum class TransferState(internal val wire: String) {
    Staging("staging"),
    Waiting("waiting"),
    Transferring("transferring"),
    Done("done"),
    Failed("failed"),
    ;

    internal companion object {
        fun parse(wire: String?): TransferState = entries.firstOrNull { it.wire == wire } ?: Staging
    }
}

/** How many of a large value's bytes have moved. */
public data class TransferProgress(val totalBytes: Long, val doneBytes: Long, val state: TransferState) {
    internal companion object {
        fun parse(json: String): TransferProgress = of(jazzJson.parseToJsonElement(json) as JsonObject)

        fun of(o: JsonObject): TransferProgress {
            fun long(k: String) = (o[k] as? JsonPrimitive)?.longOrNull ?: 0L
            return TransferProgress(long("totalBytes"), long("doneBytes"), TransferState.parse((o["state"] as? JsonPrimitive)?.content))
        }
    }
}

/** One commit's upload of large values. */
public data class Transfer(
    /** The commit's id, as [MutationError.transaction] names it. */
    val transaction: String,
    val progress: TransferProgress,
) {
    internal companion object {
        fun parseList(json: String): List<Transfer> =
            (jazzJson.parseToJsonElement(json) as JsonArray).map { element ->
                val o = element as JsonObject
                Transfer((o["transaction"] as? JsonPrimitive)?.content ?: "", TransferProgress.of(o))
            }
    }
}
