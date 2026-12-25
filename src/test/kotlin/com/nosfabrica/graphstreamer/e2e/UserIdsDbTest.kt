package com.nosfabrica.graphstreamer.e2e

import com.nosfabrica.graphstreamer.store.PostgresUserIds
import org.junit.jupiter.api.Assumptions.assumeTrue
import java.sql.DriverManager
import java.sql.Statement
import kotlin.random.Random
import kotlin.test.BeforeTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotEquals

/** The id statement's connection, against the scratch Postgres. */
class UserIdsDbTest {
    @BeforeTest
    fun setUp() {
        assumeTrue(E2E.enabled, "set GS_E2E=1 to run")
        sql {
            it.execute("CREATE SEQUENCE IF NOT EXISTS nostr_user_id_seq AS integer")
            it.execute("CREATE TABLE IF NOT EXISTS nostr_user (id integer PRIMARY KEY DEFAULT nextval('nostr_user_id_seq'), pubkey text NOT NULL UNIQUE)")
        }
    }

    private fun pubkey() = Random.nextBytes(32).joinToString("") { "%02x".format(it) }

    private fun <T> sql(block: (Statement) -> T): T = DriverManager.getConnection(E2E.pgUrl, E2E.pgUser, E2E.pgPassword).use { c -> c.createStatement().use(block) }

    /** The pools' connections, by server process: ours alone run the id statement. */
    private fun backends(): Set<Int> {
        Thread.sleep(200) // a closed connection's process takes a moment to go
        return sql { s ->
            s.executeQuery("SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND query LIKE '%INSERT INTO nostr_user (pubkey)%' AND pid <> pg_backend_pid()").use { rows ->
                buildSet { while (rows.next()) add(rows.getInt(1)) }
            }
        }
    }

    @Test
    fun callsShareOneConnection() {
        PostgresUserIds(E2E.pgUrl, E2E.pgUser, E2E.pgPassword).use { pooled ->
            pooled.idsFor(listOf(pubkey()))
            val opened = backends()
            assertEquals(1, opened.size)
            repeat(10) { pooled.idsFor(listOf(pubkey())) }
            assertEquals(opened, backends())
        }
        assertEquals(emptySet(), backends())
    }

    @Test
    fun aDroppedConnectionIsReplaced() {
        PostgresUserIds(E2E.pgUrl, E2E.pgUser, E2E.pgPassword).use { pooled ->
            pooled.idsFor(listOf(pubkey()))
            val dropped = backends().single()
            sql { it.executeQuery("SELECT pg_terminate_backend($dropped)").close() }
            Thread.sleep(1_000) // Hikari trusts, unchecked, a connection used in the last 500 ms
            assertEquals(1, pooled.idsFor(listOf(pubkey())).size)
            assertNotEquals(dropped, backends().single())
        }
    }

    /** Within the 500 ms in which Hikari hands the connection out unchecked. */
    @Test
    fun aConnectionDroppedJustAfterUseFailsNoCall() {
        PostgresUserIds(E2E.pgUrl, E2E.pgUser, E2E.pgPassword).use { pooled ->
            val known = listOf(pubkey())
            val id = pooled.idsFor(known)
            repeat(10) {
                val killed =
                    sql { s ->
                        s.executeQuery("SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = current_database() AND query LIKE '%INSERT INTO nostr_user (pubkey)%' AND pid <> pg_backend_pid()").use { rows ->
                            rows.next()
                            rows.getInt(1)
                        }
                    }
                assertEquals(1, killed)
                Thread.sleep(50) // for the server to act on it
                assertEquals(id, pooled.idsFor(known))
            }
        }
    }
}
