package tools.jazz

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.Serializable
import kotlinx.serialization.builtins.serializer
import kotlin.test.Test
import kotlin.test.assertEquals

/** A row from a subscription is the row that a read gives. */
class LiveRowTest {
    @Serializable
    data class Step(val id: String, val name: String, val parent: String? = null)

    @Serializable
    class NewStep(val name: String, val parent: String? = null)

    class StepPatch : Patch() {
        fun name(value: String) = apply { set("name", value, String.serializer()) }
    }

    object Steps : Table<Step, NewStep, StepPatch>("steps", Step.serializer(), NewStep.serializer(), ::StepPatch) {
        val id = Column("id", String.serializer())
        val name = Column("name", String.serializer())
        val parentStep = One<Step, Step>("parentStep") { Steps }
    }

    private val app = """{"format":1,"tables":{"steps":{"columns":{"name":"string","parent":"uuid?"},
        "relations":{"parentStep":{"rel":"steps","column":"parent"}}}}}"""

    @Test
    fun watch_and_subscribe_give_the_rows_that_all_gives(): Unit = runBlocking {
        // A distribution's tests may run without the native library.
        if (runCatching { Class.forName("tools.jazz.UniffiNative", false, javaClass.classLoader) }.isFailure) return@runBlocking
        val query = Steps.orderBy(Steps.name.asc())
        for ((name, rows) in mapOf(
            "the table's own rows" to query,
            "select" to query.select(Steps.name),
            "include" to query.include(Steps.parentStep),
            "select and include" to query.select(Steps.name).include(Steps.parentStep.select(Steps.name)),
            "a union" to Steps.query().union(Steps.where(Steps.name ne "z")).orderBy(Steps.name.asc()),
        )) {
            Jazz(platformOpener().open(JazzConfig().toJson(app))).use { jazz ->
                val parent = jazz.insert(Steps, NewStep("a")).id
                val live = MutableStateFlow<List<Any>?>(null)
                val deltas = MutableStateFlow<List<Delta<out Any>>>(emptyList())
                val watching = launch { jazz.watch(rows).collect { live.value = it } }
                val subscribed = launch { jazz.subscribe(rows).collect { deltas.value += it } }

                suspend fun compare(at: String) {
                    val fresh: List<Any> = jazz.all(rows)
                    withTimeoutOrNull(5_000) { live.first { it == fresh } }
                    assertEquals(fresh, live.value, "$name, $at")
                }
                compare("opened")
                assertEquals<List<Any>>(jazz.all(rows), deltas.first { it.size == 1 }[0].added, "$name, opened")

                jazz.insert(Steps, NewStep("c", parent))
                compare("added")
                assertEquals<Any>(jazz.all(rows).last(), deltas.first { it.size == 2 }[1].added.last(), "$name, added")

                jazz.update(Steps, parent) { name("b") }
                compare("updated")
                // The child comes too where its parent is included.
                val updated = deltas.first { it.size == 3 }[2].updated
                assertEquals<Set<Any>>(jazz.all(rows).filter { it in updated }.toSet(), updated.toSet(), "$name, updated")
                assertEquals(true, jazz.all(rows).first() in updated, "$name, updated")
                watching.cancel()
                subscribed.cancel()
            }
        }
    }

    /**
     * The key tells the versions of a row apart; the versions themselves don't
     * show it. A history reads whole rows: of the `select` before it, only
     * [JazzRow] is left.
     */
    @Test
    fun a_version_read_as_a_JazzRow_has_no_key(): Unit = runBlocking {
        fun version(n: Int, more: String = "") =
            """{"id":"i",$more"name":"n$n","${'$'}history":{"transactionId":"t$n","acceptedAt":$n}}"""
        fun keyed(n: Int) = version(n, """"${'$'}key":"v$n",""")
        val native = object : Native by FakeNative() {
            override fun all(queryJson: String) = "[${version(2)},${version(3)}]"
            override fun subscribe(queryJson: String, onDelta: (String) -> Unit, onError: (String, String) -> Unit): () -> Unit {
                onDelta("""{"added":[${keyed(1)},${keyed(2)}],"updated":[],"removed":[],"removedKeys":[],"reset":true}""")
                onDelta("""{"added":[${keyed(3)}],"updated":[],"removed":["i"],"removedKeys":["v1"],"reset":false}""")
                return {}
            }
        }
        val query = Steps.where(Steps.id eq "i").select(Steps.name).history()
        val jazz = Jazz(native)
        val fresh = jazz.all(query)
        assertEquals(fresh, jazz.watch(query).take(2).toList().last())
        assertEquals(fresh.last(), jazz.subscribe(query).take(2).toList().last().added.single())
    }
}
