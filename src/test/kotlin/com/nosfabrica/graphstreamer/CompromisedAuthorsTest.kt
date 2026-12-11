package com.nosfabrica.graphstreamer

import com.nosfabrica.graphstreamer.store.PostgresCompromisedAuthors
import kotlin.test.Test
import kotlin.test.assertFails

/** The read against a real Postgres is in the end-to-end suite (`e2e/CompromisedAuthorsDbTest`). */
class CompromisedAuthorsTest {
    @Test
    fun withNothingReadYetAFailedReadThrows() {
        assertFails { PostgresCompromisedAuthors("jdbc:postgresql://127.0.0.1:1/none", "u", "p").current() }
    }
}
