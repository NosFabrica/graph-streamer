package com.nosfabrica.graphstreamer.e2e

import com.nosfabrica.graphstreamer.store.PostgresCompromisedAuthors
import org.junit.jupiter.api.Assumptions.assumeTrue
import kotlin.test.Test
import kotlin.test.assertEquals

/** The domain database read, against the suite's scratch Postgres (E2E.md). */
class CompromisedAuthorsDbTest {
    @Test
    fun readsTheMarksCachesThemAndKeepsTheLastOnAFailedRead() {
        assumeTrue(E2E.enabled, "GS_E2E=1 runs the end-to-end suite")
        Stores().use { stores ->
            stores.wipe()
            stores.mark("a".repeat(64))
            var now = 0L
            val marks = PostgresCompromisedAuthors(E2E.pgUrl, E2E.pgUser, E2E.pgPassword, cacheMs = 1_000, clock = { now })
            assertEquals(setOf("a".repeat(64)), marks.current())

            stores.mark("b".repeat(64))
            assertEquals(1, marks.current().size) // cached
            now = 1_000
            assertEquals(2, marks.current().size)

            stores.pg { c -> c.createStatement().use { it.execute("DROP TABLE compromised_pubkey") } }
            now = 2_000
            assertEquals(2, marks.current().size) // the read failed: the last set stands
            stores.wipe()
        }
    }
}
