package com.nosfabrica.graphstreamer.store

import redis.clients.jedis.JedisPool

/** Whether the graph may be written now. */
fun interface WriteGate {
    fun open(): Boolean
}

/**
 * brainstorm_server's ingest gate (`ingest_gate.py`), read from the same Redis: `ingest:hold`
 * stops every writer until an operator deletes it.
 */
class RedisIngestHold(
    private val redis: JedisPool,
) : WriteGate {
    override fun open(): Boolean = redis.resource.use { it.get(HOLD_KEY) } == null

    companion object {
        const val HOLD_KEY = "ingest:hold"
    }
}
