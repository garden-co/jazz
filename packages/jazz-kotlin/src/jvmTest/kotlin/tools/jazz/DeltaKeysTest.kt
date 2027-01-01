package tools.jazz

import kotlinx.coroutines.flow.take
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals

/** The keys of a subscription's results, in its deltas. */
class DeltaKeysTest {
    /** A native core whose subscriptions get [deltas]. */
    private fun jazz(vararg deltas: String) = Jazz(
        object : Native by FakeNative() {
            override fun subscribe(queryJson: String, onDelta: (String) -> Unit, onError: (String, String) -> Unit): () -> Unit {
                deltas.forEach(onDelta)
                return {}
            }
        },
    )

    private fun row(title: String, key: String?) =
        """{"id":"i",${key?.let { "\"${'$'}key\":\"$it\"," } ?: ""}"title":"$title","rank":1,"kind":"c"}"""

    @Test
    fun a_delta_says_which_results_were_added_updated_or_removed(): Unit = runBlocking {
        val (reset, change) = jazz(
            """{"added":[${row("one", "v1")},${row("two", "v2")}],"updated":[],"removed":[],"removedKeys":[],"reset":true}""",
            """{"added":[${row("five", "v5")},${row("six", "v0")}],"updated":[${row("quatre", "v4")},${row("deux", "v2")}],
                "removed":["i","i","j"],"removedKeys":["v3","v1","w"],"reset":false}""",
        ).subscribe(Items.query()).take(2).toList()
        assertEquals(listOf("one" to "v1", "two" to "v2"), reset.added.map { it.title }.zip(reset.addedKeys))
        assertEquals(listOf("five" to "v5", "six" to "v0"), change.added.map { it.title }.zip(change.addedKeys))
        assertEquals(listOf("quatre" to "v4", "deux" to "v2"), change.updated.map { it.title }.zip(change.updatedKeys))
        assertEquals(listOf("i" to "v3", "i" to "v1", "j" to "w"), change.removed.zip(change.removedKeys))
    }

    @Test
    fun without_keys_from_the_core_they_are_the_rows_ids(): Unit = runBlocking {
        val change = jazz("""{"added":[${row("one", null)}],"updated":[${row("two", null)}],"removed":["j"],"reset":true}""")
            .subscribe(Items.query()).take(1).toList().single()
        assertEquals(listOf("i"), change.addedKeys)
        assertEquals(listOf("i"), change.updatedKeys)
        assertEquals(listOf("j"), change.removedKeys)
    }

    /** Everything an app could do with a delta before the keys, and what such a delta's keys are. */
    @Test
    fun a_delta_built_or_copied_has_no_keys_of_its_own(): Unit = runBlocking {
        val built = Delta(listOf(Item("i", "one", 1.0, ItemKind.C)), emptyList(), listOf("j"), reset = true, coalesced = false)
        val got = jazz("""{"added":[${row("one", "v1")}],"updated":[],"removed":["j"],"removedKeys":["v0"],"reset":true}""")
            .subscribe(Items.query()).take(1).toList().single()
        assertEquals(listOf("v1") to listOf("v0"), got.addedKeys to got.removedKeys)
        assertEquals(built, got)
        assertEquals(built.hashCode(), got.hashCode())
        val (added, updated, removed, reset, coalesced) = got
        val copy = got::copy
        for (made in listOf(built, got.copy(), copy(added, updated, removed, reset, coalesced))) {
            assertEquals(got, made)
            assertEquals(listOf(emptyList(), emptyList(), listOf("j")), listOf(made.addedKeys, made.updatedKeys, made.removedKeys))
        }
        assertEquals(listOf("k"), got.copy(removed = listOf("k")).removedKeys)
    }
}
