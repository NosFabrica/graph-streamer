package com.nosfabrica.graphstreamer.store

import org.slf4j.LoggerFactory
import java.sql.DriverManager

/**
 * The keys marked compromised: brainstorm_server's `compromised_pubkey` in its domain database
 * (`/admin/compromised`). What such a key publishes about others makes no edge.
 */
fun interface CompromisedAuthors {
    fun current(): Set<String>

    companion object {
        val NONE = CompromisedAuthors { emptySet() }
    }
}

/**
 * Read at most every [cacheMs]. A failed read keeps the last set, as the server's ingest does;
 * with none read yet it throws, so nothing is written without the list.
 */
class PostgresCompromisedAuthors(
    private val url: String,
    private val user: String,
    private val password: String,
    private val cacheMs: Long = 30_000,
    private val clock: () -> Long = System::currentTimeMillis,
) : CompromisedAuthors {
    private val log = LoggerFactory.getLogger(PostgresCompromisedAuthors::class.java)
    private var cached: Set<String>? = null
    private var readAt = 0L

    @Synchronized
    override fun current(): Set<String> {
        val now = clock()
        cached?.let { if (now - readAt < cacheMs) return it }
        val read =
            try {
                DriverManager.getConnection(url, user, password).use { connection ->
                    connection.prepareStatement("SELECT pubkey FROM compromised_pubkey").use { statement ->
                        statement.executeQuery().use { rows ->
                            buildSet { while (rows.next()) add(rows.getString(1)) }
                        }
                    }
                }
            } catch (e: Exception) {
                val last = cached ?: throw e
                log.warn("compromised keys: read failed, keeping the last {}", last.size, e)
                last
            }
        cached = read
        readAt = now
        return read
    }
}
