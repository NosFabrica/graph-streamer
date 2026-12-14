package com.nosfabrica.graphstreamer.store

import com.nosfabrica.graphstreamer.projection.AuthorState
import com.nosfabrica.graphstreamer.projection.Edge
import com.nosfabrica.graphstreamer.projection.ListHead
import com.nosfabrica.graphstreamer.projection.ListKind
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import org.neo4j.driver.Driver
import org.neo4j.driver.Record
import org.neo4j.driver.TransactionContext
import org.slf4j.LoggerFactory

/**
 * The graph as brainstorm_server has kept it: `(:NostrUser {pubkey})` nodes with outgoing
 * `FOLLOWS` / `MUTES` / `REPORTS` / `DESIGNATES` edges. The GrapeRank worker reads them from
 * Neo4j; there is no copy elsewhere.
 *
 * And the bookkeeping the audit compares against the relay, on the author's node:
 * `follows_event`/`follows_at`, `mutes_event`/`mutes_at`, `designations_event`/`designations_at`
 * (the list the edges came from) and `report_events` (every report of theirs, `"<created_at>:<id>"`).
 * Edges and bookkeeping are written in one transaction, so they can't disagree.
 *
 * Relationship types and property names come from [Edge] and [ListKind], never from data: a
 * fixed set of query texts, so Neo4j caches a fixed set of plans. Writes are managed
 * transactions, so the driver retries transient errors.
 *
 * Every node a write may create gets its `user_id` by the id rule: the ids of everyone the batch
 * names are committed in the Scorecard database ([userIds]) before the Neo4j transaction opens,
 * and set on each node that has none. An id is never overwritten. Without [userIds] (a dry run)
 * nothing can be written.
 */
class Neo4jGraph(
    private val driver: Driver,
    private val userIds: UserIds? = null,
) : GraphStore,
    AutoCloseable {
    override fun close() = driver.close()

    override fun read(authors: List<String>): Map<String, AuthorState> {
        if (authors.isEmpty()) return emptyMap()
        val byType = Edge.entries.associateBy { it.relType }
        val heads = HashMap<String, Pair<Map<ListKind, ListHead>, Map<String, Long>>>()
        val edges = HashMap<String, HashMap<Edge, Set<String>>>()
        driver.session().use { session ->
            session.executeRead { tx ->
                tx.run(READ_BOOKKEEPING, mapOf("authors" to authors)).list().forEach { rec ->
                    heads[rec["author"].asString()] = bookkeepingOf(rec)
                }
                tx.run(READ_EDGES, mapOf("authors" to authors)).list().forEach { rec ->
                    val edge = byType.getValue(rec["rel"].asString())
                    edges.getOrPut(rec["author"].asString()) { HashMap() }[edge] = rec["targets"].asList { it.asString() }.toSet()
                }
            }
        }
        return (heads.keys + edges.keys).associateWith { a ->
            AuthorState(edges[a].orEmpty(), heads[a]?.first.orEmpty(), heads[a]?.second.orEmpty())
        }
    }

    override fun write(changes: List<AuthorChange>) {
        if (changes.isEmpty()) return
        // Before the transaction: an id must be durable before a node carries it.
        val ids = ids(named(changes))
        val mismatched = ArrayList<String>()
        driver.session().use { session ->
            session.executeWrite { tx ->
                mismatched.clear()
                lockAndCheck(tx, changes, ids)
                for ((edge, rows) in changes.flatMap { it.edges }.groupBy { it.edge }) mismatched += writeEdges(tx, edge, rows, ids)
                val bookkeeping = changes.filter { it.bookkeepingChanged }.map { c -> bookkeepingRow(c) + ("user_id" to ids.getValue(c.author)) }
                if (bookkeeping.isNotEmpty()) {
                    mismatched += tx.run(WRITE_BOOKKEEPING, mapOf("rows" to bookkeeping)).single()["mismatched"].asList { it.asString() }
                }
            }
        }
        if (mismatched.isNotEmpty()) {
            log.error("{} nodes hold a user_id other than nostr_user's; left as they are: {}", mismatched.toSet().size, mismatched.toSet().take(5))
        }
    }

    /**
     * Takes each checked author's write lock, held to commit, and throws [WriteConflict] if their
     * bookkeeping is no longer what the changes were computed from. MERGE, so an author another
     * writer is creating is waited for, not missed.
     */
    private fun lockAndCheck(
        tx: TransactionContext,
        changes: List<AuthorChange>,
        ids: Map<String, Int>,
    ) {
        val checked = changes.filter { it.held != null }.sortedBy { it.author }
        if (checked.isEmpty()) return
        val now =
            tx
                .run(LOCK_BOOKKEEPING, mapOf("rows" to checked.map { mapOf("author" to it.author, "user_id" to ids.getValue(it.author)) }))
                .list { rec -> rec["author"].asString() to bookkeepingOf(rec) }
                .toMap()
        val stale = checked.filter { c -> now[c.author] != c.held!!.heads to c.held.reports }.map { it.author }
        if (stale.isNotEmpty()) throw WriteConflict(stale)
    }

    override fun orphanAuthors(
        edge: Edge,
        limit: Int,
    ): List<String> {
        val unrecorded = ListKind.entries.firstOrNull { it.edge == edge }?.let { "u.${it.prop}_event IS NULL" } ?: "u.report_events IS NULL"
        return driver.session().use { s ->
            s.executeRead { tx ->
                tx
                    .run("MATCH (u:NostrUser) WHERE $unrecorded AND EXISTS { (u)-[:${edge.relType}]->() } RETURN u.pubkey AS a LIMIT \$limit", mapOf("limit" to limit))
                    .list { it["a"].asString() }
            }
        }
    }

    private fun bookkeepingOf(rec: Record): Pair<Map<ListKind, ListHead>, Map<String, Long>> {
        val lists =
            ListKind.entries
                .mapNotNull { kind ->
                    val id = rec["${kind.prop}_event"]
                    val at = rec["${kind.prop}_at"]
                    if (id.isNull || at.isNull) null else kind to ListHead(id.asString(), at.asLong())
                }.toMap()
        val reports = rec["report_events"].let { if (it.isNull) emptyMap() else parseReports(it.asList { v -> v.asString() }) }
        return lists to reports
    }

    /** Every node a write may create: the authors it merges and the targets it adds. */
    private fun named(changes: List<AuthorChange>): Set<String> {
        val out = HashSet<String>()
        for (c in changes) {
            if (c.bookkeepingChanged) out += c.author
            for (e in c.edges) {
                out += e.author
                out += e.added
            }
        }
        return out
    }

    private fun ids(pubkeys: Collection<String>): Map<String, Int> =
        (userIds ?: error("no Scorecard database: the graph cannot be written")).idsFor(pubkeys)

    /** Returns the pubkeys whose node already held a different `user_id`. */
    private fun writeEdges(
        tx: TransactionContext,
        edge: Edge,
        rows: List<EdgeChange>,
        ids: Map<String, Int>,
    ): List<String> {
        val removals = rows.filter { it.removed.isNotEmpty() }.map { mapOf("author" to it.author, "targets" to it.removed.toList()) }
        val added = rows.filter { it.added.isNotEmpty() }
        if (removals.isNotEmpty()) {
            tx.run(
                """
                UNWIND ${'$'}rows AS row
                MATCH (:NostrUser {pubkey: row.author})-[r:${edge.relType}]->(t:NostrUser)
                WHERE t.pubkey IN row.targets
                DELETE r
                """,
                mapOf("rows" to removals),
            )
        }
        if (added.isEmpty()) return emptyList()
        // Not MERGE on the edge: it checks each edge against the author's, which grow with every
        // insert, so a list costs the square of its length (measured: 4,000 follows 1.2 s,
        // 8,000 2.7 s; a batch of 500 large lists over five minutes). The author's targets are
        // read once instead, and only the missing ones created: 0.1 s and 0.25 s. The added set
        // already excludes what the graph held; the check keeps a second writer from doubling an edge.
        // Each node is given its id where it has none.
        return tx
            .run(
                """
                UNWIND ${'$'}rows AS row
                MERGE (a:NostrUser {pubkey: row.author})
                FOREACH (_ IN CASE WHEN a.user_id IS NULL THEN [1] ELSE [] END | SET a.user_id = row.author_id)
                WITH a, row
                OPTIONAL MATCH (a)-[:${edge.relType}]->(held:NostrUser)
                WITH a, row, collect(held.pubkey) AS heldTargets
                UNWIND [t IN row.targets WHERE NOT t.pubkey IN heldTargets] AS tr
                    MERGE (t:NostrUser {pubkey: tr.pubkey})
                    FOREACH (_ IN CASE WHEN t.user_id IS NULL THEN [1] ELSE [] END | SET t.user_id = tr.id)
                    CREATE (a)-[:${edge.relType}]->(t)
                RETURN collect(DISTINCT CASE WHEN t.user_id <> tr.id THEN t.pubkey END) +
                       collect(DISTINCT CASE WHEN a.user_id <> row.author_id THEN a.pubkey END) AS mismatched
                """,
                mapOf(
                    "rows" to
                        added.map { c ->
                            mapOf(
                                "author" to c.author,
                                "author_id" to ids.getValue(c.author),
                                "targets" to c.added.map { mapOf("pubkey" to it, "id" to ids.getValue(it)) },
                            )
                        },
                ),
            ).single()["mismatched"]
            .asList { it.asString() }
    }

    private fun bookkeepingRow(c: AuthorChange): Map<String, Any?> {
        val row = HashMap<String, Any?>()
        row["author"] = c.author
        for (kind in ListKind.entries) {
            val head = c.target.heads[kind]
            row["${kind.prop}_event"] = head?.id
            row["${kind.prop}_at"] = head?.createdAt
        }
        // Null removes the property, so an author with no reports carries none.
        row["report_events"] = c.target.reports.entries.map { (id, at) -> "$at:$id" }.sorted().ifEmpty { null }
        return row
    }

    override fun countLists(
        kind: ListKind,
        since: Long,
        until: Long,
    ): Int =
        driver.session().use { session ->
            session.executeRead { tx ->
                tx
                    .run(
                        "MATCH (u:NostrUser) WHERE u.${kind.prop}_at >= \$since AND u.${kind.prop}_at <= \$until RETURN count(u) AS n",
                        mapOf("since" to since, "until" to until),
                    ).single()["n"]
                    .asInt()
            }
        }

    override fun lists(
        kind: ListKind,
        since: Long,
        until: Long,
    ): List<IdAndTime> =
        driver.session().use { session ->
            session.executeRead { tx ->
                tx
                    .run(
                        "MATCH (u:NostrUser) WHERE u.${kind.prop}_at >= \$since AND u.${kind.prop}_at <= \$until " +
                            "RETURN u.${kind.prop}_event AS id, u.${kind.prop}_at AS at",
                        mapOf("since" to since, "until" to until),
                    ).list { IdAndTime(it["at"].asLong(), it["id"].asString()) }
            }
        }

    override fun authorsOfLists(
        kind: ListKind,
        ids: List<String>,
    ): List<String> =
        ids.chunked(ID_CHUNK).flatMap { chunk ->
            driver.session().use { session ->
                session.executeRead { tx ->
                    tx
                        .run("MATCH (u:NostrUser) WHERE u.${kind.prop}_event IN \$ids RETURN u.pubkey AS pubkey", mapOf("ids" to chunk))
                        .list { it["pubkey"].asString() }
                }
            }
        }

    override fun reports(): List<Pair<String, IdAndTime>> =
        driver.session().use { session ->
            session.executeRead { tx ->
                tx
                    .run("MATCH (u:NostrUser) WHERE u.report_events IS NOT NULL RETURN u.pubkey AS author, u.report_events AS events")
                    .list { rec ->
                        val author = rec["author"].asString()
                        parseReports(rec["events"].asList { it.asString() }).map { (id, at) -> author to IdAndTime(at, id) }
                    }.flatten()
            }
        }

    override fun ensureIndexes() {
        driver.session().use { session ->
            // Every write MERGEs on the pubkey, so without this each one scans every node. The
            // server creates the same constraint, under the same name, so whichever starts first wins.
            session.run(PUBKEY_CONSTRAINT).consume()
            session.run(USER_ID_CONSTRAINT).consume()
            for (kind in ListKind.entries) {
                for (suffix in listOf("at", "event")) {
                    val prop = "${kind.prop}_$suffix"
                    session.run("CREATE RANGE INDEX graph_streamer_$prop IF NOT EXISTS FOR (u:NostrUser) ON (u.$prop)").consume()
                }
            }
        }
    }

    companion object {
        private const val ID_CHUNK = 1_000

        /** brainstorm_server's `create_pubkey_index`, verbatim in name and definition. */
        const val PUBKEY_CONSTRAINT = "CREATE CONSTRAINT nostr_user_pubkey IF NOT EXISTS FOR (u:NostrUser) REQUIRE u.pubkey IS UNIQUE"

        /** brainstorm_server's constraint on the id, verbatim in name and definition. */
        const val USER_ID_CONSTRAINT = "CREATE CONSTRAINT nostr_user_user_id IF NOT EXISTS FOR (u:NostrUser) REQUIRE u.user_id IS UNIQUE"

        private val log = LoggerFactory.getLogger(Neo4jGraph::class.java)

        private val READ_BOOKKEEPING =
            """
            UNWIND ${'$'}authors AS a
            MATCH (u:NostrUser {pubkey: a})
            RETURN a AS author,
                   u.follows_event AS follows_event, u.follows_at AS follows_at,
                   u.mutes_event AS mutes_event, u.mutes_at AS mutes_at,
                   u.designations_event AS designations_event, u.designations_at AS designations_at,
                   u.report_events AS report_events
            """.trimIndent()

        private val LOCK_BOOKKEEPING =
            """
            UNWIND ${'$'}rows AS row
            MERGE (u:NostrUser {pubkey: row.author})
            FOREACH (_ IN CASE WHEN u.user_id IS NULL THEN [1] ELSE [] END | SET u.user_id = row.user_id)
            SET u._lock = true REMOVE u._lock
            RETURN row.author AS author,
                   u.follows_event AS follows_event, u.follows_at AS follows_at,
                   u.mutes_event AS mutes_event, u.mutes_at AS mutes_at,
                   u.designations_event AS designations_event, u.designations_at AS designations_at,
                   u.report_events AS report_events
            """.trimIndent()

        private val READ_EDGES =
            """
            UNWIND ${'$'}authors AS a
            MATCH (:NostrUser {pubkey: a})-[r:FOLLOWS|MUTES|REPORTS|DESIGNATES]->(t:NostrUser)
            RETURN a AS author, type(r) AS rel, collect(t.pubkey) AS targets
            """.trimIndent()

        private val WRITE_BOOKKEEPING =
            """
            UNWIND ${'$'}rows AS row
            MERGE (u:NostrUser {pubkey: row.author})
            FOREACH (_ IN CASE WHEN u.user_id IS NULL THEN [1] ELSE [] END | SET u.user_id = row.user_id)
            SET u.follows_event = row.follows_event, u.follows_at = row.follows_at,
                u.mutes_event = row.mutes_event, u.mutes_at = row.mutes_at,
                u.designations_event = row.designations_event, u.designations_at = row.designations_at,
                u.report_events = row.report_events
            RETURN collect(DISTINCT CASE WHEN u.user_id <> row.user_id THEN u.pubkey END) AS mismatched
            """.trimIndent()

        /** `"<created_at>:<id>"` entries → id → created_at; anything malformed is skipped. */
        fun parseReports(entries: List<String>): Map<String, Long> =
            entries
                .mapNotNull { e ->
                    val colon = e.indexOf(':')
                    val at = if (colon > 0) e.substring(0, colon).toLongOrNull() else null
                    if (at == null) null else e.substring(colon + 1) to at
                }.toMap()
    }
}
