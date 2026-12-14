package com.nosfabrica.graphstreamer.projection

import com.nosfabrica.graphstreamer.RelayFilters
import com.nosfabrica.graphstreamer.store.AuthorChange
import com.nosfabrica.graphstreamer.store.AuthorSource
import com.nosfabrica.graphstreamer.store.CompromisedAuthors
import com.nosfabrica.graphstreamer.store.EdgeChange
import com.nosfabrica.graphstreamer.store.GraphStore
import com.nosfabrica.graphstreamer.store.IncompleteRead
import com.nosfabrica.graphstreamer.store.StreamerState
import com.nosfabrica.graphstreamer.store.WriteConflict
import com.nosfabrica.graphstreamer.store.WriteGate
import com.vitorpamplona.quartz.nip01Core.core.Event
import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import org.slf4j.LoggerFactory
import java.util.concurrent.atomic.AtomicLong

/**
 * The only writer to the graph. Two ways in:
 *
 * - [apply]: lists and reports as they arrive (live, or downloaded by an audit). A list replaces
 *   the one the graph holds only if it is newer; a report adds its targets.
 * - [recompute]: authors an audit found the relay no longer holds an event of are rebuilt from
 *   what the relay holds now. The relay has already applied the deletion, the vanish or the
 *   expiry, so this is how anything leaves the graph.
 *
 * Every write is read-compute-write under one lock, so the two never interleave on an author.
 * With [dryRun] the changes are counted and logged, and the graph is not touched.
 *
 * While [gate] is closed (`ingest:hold`) nothing is read or written: each way in waits, so the
 * live stream takes no further batch and its resume point stays where the last write left it.
 */
class Projector(
    private val graph: GraphStore,
    private val source: AuthorSource,
    private val dryRun: Boolean,
    /** Authors recomputed from the relay per read. */
    val batchSize: Int,
    private val clock: () -> Long = { System.currentTimeMillis() / 1000 },
    private val gate: WriteGate = WriteGate { true },
    private val gatePollMs: Long = 5_000,
    /** Their events are recorded, their edges not (brainstorm_server's compromised accounts). */
    private val compromised: CompromisedAuthors = CompromisedAuthors.NONE,
    /** Keeps the marks across restarts, so a key unmarked while down gets its edges back. */
    private val state: StreamerState? = null,
) {
    private val log = LoggerFactory.getLogger(Projector::class.java)
    private val lock = Mutex()

    val eventsApplied = AtomicLong()
    val authorsRecomputed = AtomicLong()
    val authorsWritten = AtomicLong()
    val writeConflicts = AtomicLong()
    val edgesAdded = Edge.entries.associateWith { AtomicLong() }
    val edgesRemoved = Edge.entries.associateWith { AtomicLong() }

    /**
     * Applies [events]; returns the ones the graph did not record, with why: an audit downloads
     * those again every time, so it counts them.
     */
    suspend fun apply(events: List<Event>): List<Ignored> {
        val graphEvents = events.filter { it.kind in RelayFilters.GRAPH_KINDS }.distinctBy { it.id }
        if (graphEvents.isEmpty()) return emptyList()
        val byAuthor = graphEvents.groupBy { it.pubKey }
        val ignored = ArrayList<Ignored>()
        writing {
            retrying { applyOnce(byAuthor, ignored) }
            eventsApplied.addAndGet(graphEvents.size.toLong())
        }
        return ignored
    }

    private suspend fun applyOnce(
        byAuthor: Map<String, List<Event>>,
        ignored: MutableList<Ignored>,
    ) {
        ignored.clear()
        val marked = compromised.current()
        val current = graph.read(byAuthor.keys.toList())
        val now = clock()
        // A report adds its targets to the ones held, which is right only if the held ones are
        // ours. Report edges with no report ids came from another writer (the server's
        // consumer, before cutover), so that author is rebuilt from the relay instead.
        val adopting =
            byAuthor.filter { (author, mine) ->
                val held = current[author]
                held != null && held.reports.isEmpty() && held.edges(Edge.REPORTS).isNotEmpty() && mine.any { it.kind == RelayFilters.REPORTS }
            }.keys
        val fromRelay =
            if (adopting.isEmpty()) {
                emptyMap()
            } else {
                try {
                    source.currentEvents(adopting.toList()).groupBy { it.pubKey }.let { relay -> adopting.associateWith { relay[it].orEmpty() } }
                } catch (e: IncompleteRead) {
                    // Not recorded, so the audit downloads them again and this is retried.
                    log.warn("adopting {} authors' reports: the relay did not drain; left for the next audit", adopting.size)
                    null
                }
            }
        commit(
            byAuthor.mapNotNull { (author, mine) ->
                val held = current[author] ?: AuthorState()
                if (author in adopting && fromRelay == null) {
                    mine.forEach { ignored += Ignored(it, "its author's reports could not be read back") }
                    return@mapNotNull null
                }
                val target = fromRelay?.get(author)?.let { GraphRules.fromRelay(author, it, now) } ?: GraphRules.apply(author, held, mine, now)
                for (e in mine) {
                    val recorded = target.heads.values.any { it.id == e.id } || e.id in target.reports
                    if (!recorded) ignored += Ignored(e, GraphRules.whyNotRecorded(e, held, now))
                }
                change(author, held, cut(author, target, marked))
            },
        )
    }

    /** An event [apply] did not record. */
    data class Ignored(
        val event: Event,
        val reason: String,
    )

    /**
     * Rebuilds [authors] (at most [batchSize]) from what the relay holds for them now; returns how
     * many. Throws, writing nothing, unless the relay's answer drained.
     */
    suspend fun recompute(authors: List<String>): Int =
        writing {
            if (authors.isEmpty()) return@writing 0
            // Throws IncompleteRead unless the relay drained: half an answer would read as deletions.
            retrying {
                // Read again on a conflict too: the other writer's list may be on the relay by then.
                val byAuthor = source.currentEvents(authors).groupBy { it.pubKey }
                val marked = compromised.current()
                val current = graph.read(authors)
                val now = clock()
                commit(
                    authors.mapNotNull { author ->
                        change(author, current[author] ?: AuthorState(), cut(author, GraphRules.fromRelay(author, byAuthor[author].orEmpty(), now), marked))
                    },
                )
            }
            authorsRecomputed.addAndGet(authors.size.toLong())
            authors.size
        }

    /** A marked author keeps the bookkeeping (the audit still compares their events) and no edge. */
    private fun cut(
        author: String,
        target: AuthorState,
        marked: Set<String>,
    ): AuthorState = if (author in marked) target.copy(edges = emptyMap()) else target

    private var lastMarked: Set<String>? = null

    /**
     * Recomputes every author marked or unmarked since the last call: a newly marked one loses
     * their edges, an unmarked one gets their lists back from the relay. The first call
     * recomputes every marked author and every one unmarked since the marks were last saved, so
     * a change made while this service was down still counts. A dry run saves no marks: it cut
     * nothing.
     */
    suspend fun followMarks(): Int {
        val marked = compromised.current()
        val first = lastMarked == null
        val last = lastMarked ?: state?.marked().orEmpty()
        val changed = (marked - last) + (last - marked) + (if (first) marked else emptySet())
        var done = 0
        for (batch in changed.sorted().chunked(batchSize)) done += recompute(batch)
        lastMarked = marked
        if (!dryRun && (first || changed.isNotEmpty())) state?.putMarked(marked)
        if (done > 0) log.info("compromised keys: recomputed {} marked or unmarked authors", done)
        return done
    }

    /**
     * [block] (read, compute, write) again when another writer (the server's ingest) changed an
     * author between its read and its write; a write is a diff from what was read.
     */
    private suspend fun retrying(block: suspend () -> Unit) {
        repeat(CONFLICT_ATTEMPTS - 1) { attempt ->
            try {
                return block()
            } catch (e: WriteConflict) {
                writeConflicts.incrementAndGet()
                log.info("write conflict (attempt {}): {}; reading again", attempt + 1, e.message)
            }
        }
        block()
    }

    /** Under the lock, once the gate is open. A dry run writes nothing, so it never waits. */
    private suspend fun <T> writing(block: suspend () -> T): T =
        lock.withLock {
            var waited = false
            while (!dryRun && !gate.open()) {
                if (!waited) log.warn("writes are held (ingest:hold); waiting")
                waited = true
                delay(gatePollMs)
            }
            if (waited) log.info("writes resumed")
            block()
        }

    private fun change(
        author: String,
        held: AuthorState,
        target: AuthorState,
    ): AuthorChange? {
        val edges =
            Edge.entries.mapNotNull { edge ->
                val want = target.edges(edge)
                val have = held.edges(edge)
                val added = want - have
                val removed = have - want
                if (added.isEmpty() && removed.isEmpty()) null else EdgeChange(author, edge, added, removed)
            }
        val bookkeepingChanged = held.heads != target.heads || held.reports != target.reports
        return if (edges.isEmpty() && !bookkeepingChanged) null else AuthorChange(author, edges, target, bookkeepingChanged, held)
    }

    private fun commit(changes: List<AuthorChange>) {
        if (changes.isEmpty()) return
        for (c in changes) {
            for (e in c.edges) {
                edgesAdded.getValue(e.edge).addAndGet(e.added.size.toLong())
                edgesRemoved.getValue(e.edge).addAndGet(e.removed.size.toLong())
            }
        }
        authorsWritten.addAndGet(changes.size.toLong())
        if (dryRun) {
            changes.take(DRY_RUN_SAMPLE).forEach { c ->
                log.debug("dry-run {}: {}", c.author, c.edges.joinToString { "${it.edge} +${it.added.size} -${it.removed.size}" })
            }
        } else {
            graph.write(changes)
        }
    }

    fun stats(): String =
        "applied=${eventsApplied.get()} recomputed=${authorsRecomputed.get()} authorsWritten=${authorsWritten.get()} " +
            Edge.entries.joinToString(" ") { "${it.name.lowercase()}=+${edgesAdded.getValue(it).get()}/-${edgesRemoved.getValue(it).get()}" } +
            if (dryRun) " (dry run)" else ""

    companion object {
        private const val DRY_RUN_SAMPLE = 5
        private const val CONFLICT_ATTEMPTS = 5
    }
}
