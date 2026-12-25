package com.nosfabrica.graphstreamer.store

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import java.sql.Connection
import java.sql.SQLException
import java.sql.SQLTransientConnectionException

/**
 * Pubkey → User id, from `nostr_user` in the Scorecard database. The table is the contract
 * (brainstorm_server owns its schema); this is the same statement the server runs.
 */
fun interface UserIds {
    /** The id of every pubkey, giving one to any that has none. Committed before it returns. */
    fun idsFor(pubkeys: Collection<String>): Map<String, Int>
}

/**
 * Keeps one connection open between calls: writes are made one at a time. It is opened by the
 * first call, not here, and replaced when Postgres drops it. Hikari trusts, unchecked, one used in
 * the last 500 ms, so a call that finds it dropped is made once more, on a new one: asking twice
 * gives the same ids.
 */
class PostgresUserIds(
    url: String,
    user: String,
    password: String,
) : UserIds,
    AutoCloseable {
    private val pool =
        HikariDataSource(
            HikariConfig().apply {
                poolName = "scorecard"
                jdbcUrl = url
                username = user
                this.password = password
                maximumPoolSize = 1
                minimumIdle = 0
                initializationFailTimeout = -1 // a database that is down fails the write, not the start
                connectionTimeout = 10_000
                // Never a server-side prepared statement: a reused one could be planned without
                // looking at the batch's size, and fails behind a transaction-pooling pgbouncer.
                addDataSourceProperty("prepareThreshold", "0")
            },
        )

    override fun close() = pool.close()

    override fun idsFor(pubkeys: Collection<String>): Map<String, Int> {
        val wanted = pubkeys.distinct()
        if (wanted.isEmpty()) return emptyMap()
        wanted.firstOrNull { !HEX64.matches(it) }?.let { error("not a 64-char lowercase hex pubkey: ${it.take(80)}") }
        return try {
            ask(wanted)
        } catch (e: SQLException) {
            if (!dropped(e)) throw e
            ask(wanted)
        }
    }

    /** Postgres closed the connection under us. Not a failure to get one: the pool already retried that. */
    private fun dropped(e: SQLException): Boolean = e !is SQLTransientConnectionException && e.sqlState.orEmpty().let { it.startsWith("08") || it.startsWith("57P") }

    private fun ask(wanted: List<String>): Map<String, Int> {
        // Autocommit: each statement is its own committed transaction.
        pool.connection.use { connection ->
            val found = HashMap<String, Int>(wanted.size * 2)
            for (chunk in wanted.chunked(CHUNK)) {
                found += query(connection, CREATE, chunk)
                // A concurrent writer inserted these first; its rows were not in our snapshot.
                val missing = chunk.filterNot(found::containsKey)
                if (missing.isNotEmpty()) found += query(connection, READ, missing)
            }
            check(found.size == wanted.size) { "${wanted.size - found.size} pubkeys were given no user id" }
            return found
        }
    }

    private fun query(
        connection: Connection,
        sql: String,
        pubkeys: List<String>,
    ): MutableMap<String, Int> =
        connection.prepareStatement(sql).use { statement ->
            statement.setArray(1, connection.createArrayOf("text", pubkeys.toTypedArray()))
            statement.executeQuery().use { rows ->
                val out = HashMap<String, Int>(pubkeys.size * 2)
                while (rows.next()) out[rows.getString("pubkey")] = rows.getInt("id")
                out
            }
        }

    companion object {
        private val HEX64 = Regex("[0-9a-f]{64}")
        private const val CHUNK = 50_000

        // Only missing pubkeys reach the INSERT, so a known one never draws from the sequence.
        // Sorted, so overlapping batches lock index entries in one order.
        private const val CREATE = """
            WITH input AS (
                SELECT DISTINCT pubkey FROM unnest(?) AS t(pubkey)
            ), inserted AS (
                INSERT INTO nostr_user (pubkey)
                SELECT i.pubkey FROM input i
                WHERE NOT EXISTS (SELECT 1 FROM nostr_user u WHERE u.pubkey = i.pubkey)
                ORDER BY i.pubkey
                ON CONFLICT (pubkey) DO NOTHING
                RETURNING id, pubkey
            )
            SELECT id, pubkey FROM inserted
            UNION ALL
            SELECT u.id, u.pubkey FROM nostr_user u JOIN input i USING (pubkey)
        """

        private const val READ = "SELECT id, pubkey FROM nostr_user WHERE pubkey = ANY(?)"
    }
}
