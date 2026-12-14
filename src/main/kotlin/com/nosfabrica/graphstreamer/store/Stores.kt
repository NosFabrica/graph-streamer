package com.nosfabrica.graphstreamer.store

import com.nosfabrica.graphstreamer.projection.AuthorState
import com.nosfabrica.graphstreamer.projection.Edge
import com.nosfabrica.graphstreamer.projection.ListKind
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime

/**
 * The service's own small state: where the live stream resumes after a restart, and the last
 * audit's report. One node in the same Neo4j as the graph in production ([Neo4jStreamerState]).
 */
interface StreamerState {
    /** When the last complete audit finished, epoch seconds: the next is due [Config.auditEveryHours] later. */
    fun lastAuditFinishedAt(): Long?

    /** When the last audit ended, complete or not: an incomplete one is retried [Config.auditRetryMinutes] later. */
    fun lastAuditEndedAt(): Long?

    /** Where the live stream resumes after a restart: the last `since` it would have reconnected from. */
    fun liveSince(): Long?

    fun putLiveSince(since: Long)

    fun putAuditReport(report: Map<String, String>)

    /** Whether a sweep of [name] (an audited kind) found no orphan: every edge of it is ours. */
    fun adopted(name: String): Boolean

    fun markAdopted(name: String)

    /** The compromised keys the graph's edges were last cut for; null before the first write. */
    fun marked(): Set<String>?

    fun putMarked(keys: Set<String>)
}

/** One author's edges of one type moving from what the graph holds to what their events say. */
data class EdgeChange(
    val author: String,
    val edge: Edge,
    val added: Set<String>,
    val removed: Set<String>,
)

/**
 * One author's write: the edge changes, and, when [bookkeepingChanged], the list heads and report
 * ids of [target] to record on their node. With [held], the write goes ahead only if the node's
 * bookkeeping is still that ([WriteConflict] otherwise): the changes are a diff from it.
 */
data class AuthorChange(
    val author: String,
    val edges: List<EdgeChange>,
    val target: AuthorState,
    val bookkeepingChanged: Boolean,
    val held: AuthorState? = null,
)

/** Another writer changed these authors between the read and the write; nothing was written. */
class WriteConflict(
    val authors: List<String>,
) : RuntimeException("${authors.size} authors changed since they were read, e.g. ${authors.take(3)}")

/** The graph: Neo4j edges and bookkeeping. */
interface GraphStore {
    /** What the graph holds for each of [authors]; an author it knows nothing of is absent. */
    fun read(authors: List<String>): Map<String, AuthorState>

    /** Writes the changes in one Neo4j transaction; throws [WriteConflict], writing nothing, if a [AuthorChange.held] is stale. */
    fun write(changes: List<AuthorChange>)

    /** How many authors' [kind] list was created in `[since, until]`. */
    fun countLists(
        kind: ListKind,
        since: Long,
        until: Long,
    ): Int

    /** The `(created_at, id)` of every [kind] list created in `[since, until]`. */
    fun lists(
        kind: ListKind,
        since: Long,
        until: Long,
    ): List<IdAndTime>

    /** The authors whose recorded [kind] list is one of [ids]. */
    fun authorsOfLists(
        kind: ListKind,
        ids: List<String>,
    ): List<String>

    /** Every recorded report, with its author. Reports are few, so this is read whole. */
    fun reports(): List<Pair<String, IdAndTime>>

    /** Creates the pubkey constraint every write merges on, and the indexes the audit reads lists through. */
    fun ensureIndexes()

    /**
     * Authors with outgoing [edge] edges and no bookkeeping for them (no list head; for reports,
     * no report ids): edges another writer made, which no audit compares. At most [limit].
     */
    fun orphanAuthors(
        edge: Edge,
        limit: Int,
    ): List<String>
}

/** The relay, read by author. */
interface AuthorSource {
    /** Everything the relay holds for [authors] in the graph kinds. Throws [IncompleteRead] unless the relay drained. */
    suspend fun currentEvents(authors: List<String>): List<Event>
}

/** A read that did not finish: acting on it would read as deletions. */
class IncompleteRead(
    message: String,
) : Exception(message)
