package com.nosfabrica.graphstreamer

import com.nosfabrica.graphstreamer.projection.AuthorState
import com.nosfabrica.graphstreamer.projection.Edge
import com.nosfabrica.graphstreamer.store.AuthorChange
import com.nosfabrica.graphstreamer.store.EdgeChange
import com.nosfabrica.graphstreamer.store.Neo4jGraph
import com.nosfabrica.graphstreamer.store.UserIds
import org.neo4j.driver.AuthTokens
import org.neo4j.driver.Driver
import org.neo4j.driver.GraphDatabase
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * The schema and edge writes on a real Neo4j; skipped unless NEO4J_TEST_URL is set (with
 * NEO4J_TEST_USERNAME and NEO4J_TEST_PASSWORD). Point it at a scratch database: the schema test
 * drops the constraint first, to prove it is the streamer that creates it.
 */
class Neo4jSchemaTest {
    private val url = System.getenv("NEO4J_TEST_URL")

    @Test
    fun ensureIndexesCreatesTheServersPubkeyConstraint() {
        if (url == null) return
        val driver = GraphDatabase.driver(url, AuthTokens.basic(System.getenv("NEO4J_TEST_USERNAME") ?: "neo4j", System.getenv("NEO4J_TEST_PASSWORD") ?: ""))
        Neo4jGraph(driver).use { graph ->
            driver.session().use { it.run("DROP CONSTRAINT nostr_user_pubkey IF EXISTS").consume() }
            graph.ensureIndexes()
            graph.ensureIndexes() // idempotent, like the server's
            driver.session().use { session ->
                val row =
                    session
                        .run("SHOW CONSTRAINTS YIELD name, type, labelsOrTypes, properties WHERE name = 'nostr_user_pubkey' RETURN type, labelsOrTypes, properties")
                        .list()
                        .single()
                assertEquals("UNIQUENESS", row["type"].asString())
                assertEquals(listOf("NostrUser"), row["labelsOrTypes"].asList { it.asString() })
                assertEquals(listOf("pubkey"), row["properties"].asList { it.asString() })
                val indexes = session.run("SHOW INDEXES YIELD name RETURN collect(name) AS names").single()["names"].asList { it.asString() }
                assertTrue(indexes.containsAll(listOf("graph_streamer_follows_at", "graph_streamer_follows_event")), "$indexes")
            }
        }
    }

    @Test
    fun writingAnEdgeTheGraphHoldsDoesNotDoubleIt() {
        if (url == null) return
        val driver = GraphDatabase.driver(url, AuthTokens.basic(System.getenv("NEO4J_TEST_USERNAME") ?: "neo4j", System.getenv("NEO4J_TEST_PASSWORD") ?: ""))
        val author = "test-author-edges"
        val targets = (1..3).map { "test-target-edges-$it" }
        val ids = (listOf(author) + targets).withIndex().associate { (i, pubkey) -> pubkey to 2_000_000_000 + i }
        Neo4jGraph(driver, UserIds { wanted -> wanted.associateWith(ids::getValue) }).use { graph ->
            fun clear() {
                driver.session().use { it.run("MATCH (u:NostrUser) WHERE u.pubkey STARTS WITH 'test-' DETACH DELETE u").consume() }
            }
            clear()
            try {
                graph.ensureIndexes()
                writeTwice(graph, driver, author, targets)
            } finally {
                // A failed assertion must not leave a doubled edge in a shared scratch database.
                clear()
            }
        }
    }

    private fun writeTwice(
        graph: Neo4jGraph,
        driver: Driver,
        author: String,
        targets: List<String>,
    ) {
        fun add(added: Set<String>) =
            graph.write(listOf(AuthorChange(author, listOf(EdgeChange(author, Edge.FOLLOWS, targets.toSet(), added, emptySet())), AuthorState(), false)))

        add(setOf(targets[0]))
        // As a second writer would: the first target again, beside two new ones.
        add(targets.toSet())

        driver.session().use { session ->
            val counts =
                session
                    .run("MATCH (:NostrUser {pubkey: \$a})-[r:FOLLOWS]->(t:NostrUser) RETURN t.pubkey AS t, count(r) AS n", mapOf("a" to author))
                    .list()
                    .associate { it["t"].asString() to it["n"].asLong() }
            assertEquals(targets.associateWith { 1L }, counts)
        }
    }
}
