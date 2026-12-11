package com.nosfabrica.graphstreamer

import com.nosfabrica.graphstreamer.projection.AuthorState
import com.nosfabrica.graphstreamer.projection.Edge
import com.nosfabrica.graphstreamer.projection.ListHead
import com.nosfabrica.graphstreamer.projection.ListKind
import com.nosfabrica.graphstreamer.store.AuthorChange
import com.nosfabrica.graphstreamer.store.EdgeChange
import com.nosfabrica.graphstreamer.store.Neo4jGraph
import com.nosfabrica.graphstreamer.store.UserIds
import com.nosfabrica.graphstreamer.store.WriteConflict
import org.neo4j.driver.AuthTokens
import org.neo4j.driver.Driver
import org.neo4j.driver.GraphDatabase
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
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
                aRemovalAndABookkeepingOnlyWriteNeedNoOtherIds(driver, author, targets, ids)
            } finally {
                // A failed assertion must not leave a doubled edge in a shared scratch database.
                clear()
            }
        }
    }

    @Test
    fun aWriteFromAStaleReadWritesNothingAndAFreshOneWrites() {
        if (url == null) return
        val driver = GraphDatabase.driver(url, AuthTokens.basic(System.getenv("NEO4J_TEST_USERNAME") ?: "neo4j", System.getenv("NEO4J_TEST_PASSWORD") ?: ""))
        val author = "test-author-stale"
        val target = "test-target-stale"
        val ids = mapOf(author to 2_000_000_100, target to 2_000_000_101)
        Neo4jGraph(driver, UserIds { wanted -> wanted.associateWith(ids::getValue) }).use { graph ->
            fun clear() {
                driver.session().use { it.run("MATCH (u:NostrUser) WHERE u.pubkey STARTS WITH 'test-' DETACH DELETE u").consume() }
            }
            clear()
            try {
                val older = AuthorState(heads = mapOf(ListKind.FOLLOWS to ListHead("a".repeat(64), 100)))
                val newer = AuthorState(heads = mapOf(ListKind.FOLLOWS to ListHead("b".repeat(64), 200)))
                // Another writer recorded the newer list after this one read none.
                graph.write(listOf(AuthorChange(author, emptyList(), newer, true, held = AuthorState())))
                val stale = AuthorChange(author, listOf(EdgeChange(author, Edge.FOLLOWS, setOf(target), emptySet())), older, true, held = AuthorState())
                assertFailsWith<WriteConflict> { graph.write(listOf(stale)) }
                assertEquals(newer.heads, graph.read(listOf(author)).getValue(author).heads)
                assertEquals(emptySet(), graph.read(listOf(author)).getValue(author).edges(Edge.FOLLOWS))

                graph.write(listOf(stale.copy(held = newer)))
                assertEquals(setOf(target), graph.read(listOf(author)).getValue(author).edges(Edge.FOLLOWS))
            } finally {
                clear()
            }
        }
    }

    /** The ids asked for are the author's and the added targets': removals and a bare list head need none. */
    private fun aRemovalAndABookkeepingOnlyWriteNeedNoOtherIds(
        driver: Driver,
        author: String,
        targets: List<String>,
        ids: Map<String, Int>,
    ) {
        val asked = mutableListOf<Collection<String>>()
        Neo4jGraph(
            driver,
            UserIds { wanted ->
                asked += wanted
                wanted.associateWith(ids::getValue)
            },
        ).let { strict ->
            strict.write(listOf(AuthorChange(author, listOf(EdgeChange(author, Edge.FOLLOWS, emptySet(), setOf(targets[0]))), AuthorState(), false)))
            strict.write(listOf(AuthorChange(author, emptyList(), AuthorState(heads = mapOf(ListKind.FOLLOWS to ListHead("e".repeat(64), 100))), true)))
            strict.write(listOf(AuthorChange(author, listOf(EdgeChange(author, Edge.DESIGNATES, setOf(targets[1]), emptySet())), AuthorState(), false)))
        }
        assertEquals(listOf(setOf(author), setOf(author), setOf(author, targets[1])), asked.map { it.toSet() })
        driver.session().use { session ->
            val edges =
                session
                    .run("MATCH (:NostrUser {pubkey: \$a})-[r]->(t:NostrUser) RETURN type(r) AS rel, collect(t.pubkey) AS t", mapOf("a" to author))
                    .list()
                    .associate { it["rel"].asString() to it["t"].asList { v -> v.asString() }.toSet() }
            assertEquals(mapOf("FOLLOWS" to targets.drop(1).toSet(), "DESIGNATES" to setOf(targets[1])), edges)
            assertEquals("e".repeat(64), session.run("MATCH (u:NostrUser {pubkey: \$a}) RETURN u.follows_event AS e", mapOf("a" to author)).single()["e"].asString())
        }
    }

    private fun writeTwice(
        graph: Neo4jGraph,
        driver: Driver,
        author: String,
        targets: List<String>,
    ) {
        fun add(added: Set<String>) =
            graph.write(listOf(AuthorChange(author, listOf(EdgeChange(author, Edge.FOLLOWS, added, emptySet())), AuthorState(), false)))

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
