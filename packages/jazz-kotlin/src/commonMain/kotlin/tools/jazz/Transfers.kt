package tools.jazz

import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.transformWhile
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonNull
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

/** What a [Transfer] moves. */
public enum class TransferDirection { Upload, Download }

/** One commit's upload of large values, or the download of a value [Jazz.downloadProgressChanges] follows. */
public data class Transfer(
    val direction: TransferDirection,
    /** An upload's commit id, as [MutationError.transaction] names it; `null` for a download. */
    val transaction: String?,
    val progress: TransferProgress,
    /** A download's value: its table, row id and column; `null` for an upload. */
    val table: String? = null,
    val id: String? = null,
    val column: String? = null,
) {
    internal companion object {
        fun parseList(json: String): List<Transfer> =
            (jazzJson.parseToJsonElement(json) as JsonArray).map { element ->
                val o = element as JsonObject
                fun string(k: String) = (o[k] as? JsonPrimitive)?.takeUnless { it is JsonNull }?.content
                Transfer(
                    if (string("direction") == "download") TransferDirection.Download else TransferDirection.Upload,
                    string("transaction"),
                    TransferProgress.of(o),
                    string("table"),
                    string("id"),
                    string("column"),
                )
            }
    }
}

/**
 * A finished streamed write ([Jazz.insertStreaming] and the rest): the row
 * it wrote, and its value's upload to the server, as TS's write handle.
 */
public class Write<Row : Any> internal constructor(
    /** The row as written. */
    public val value: Row,
    /** The write's id, as [Transfer] and [MutationError] name it; `null` when it wrote nothing. */
    public val transaction: String?,
    private val jazz: Jazz,
) {
    /**
     * How far the upload has got; `null` for a write without large values
     * (a value held inline), or one finished long enough ago to be
     * forgotten (the last 64 finished are kept).
     */
    public suspend fun progress(): TransferProgress? = transaction?.let { jazz.transferProgress(it) }

    /**
     * The upload's progress, the current one first, then each change, until
     * it is done or failed. A write without large values emits nothing.
     */
    public val progressChanges: Flow<TransferProgress>
        get() = flow {
            val transaction = transaction ?: return@flow
            val current = jazz.transferProgress(transaction) ?: return@flow
            emit(current)
            if (current.finished) return@flow
            jazz.transferChanges.collect { transfers ->
                transfers.filter { it.direction == TransferDirection.Upload && it.transaction == transaction }.forEach { emit(it.progress) }
            }
        }.transformWhile { progress ->
            emit(progress)
            !progress.finished
        }
}

private val TransferProgress.finished: Boolean
    get() = state == TransferState.Done || state == TransferState.Failed
