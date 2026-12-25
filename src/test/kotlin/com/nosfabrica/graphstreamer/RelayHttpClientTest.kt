package com.nosfabrica.graphstreamer

import com.nosfabrica.graphstreamer.relay.relayHttpClient
import com.sun.net.httpserver.HttpServer
import okhttp3.Request
import okhttp3.WebSocketListener
import java.net.InetSocketAddress
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals

class RelayHttpClientTest {
    @Test
    fun theWebSocketHandshakeNamesTheService() {
        val seen = CompletableFuture<String>()
        val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        server.createContext("/") { exchange ->
            seen.complete(exchange.requestHeaders.getFirst("User-Agent").orEmpty())
            exchange.sendResponseHeaders(400, -1) // the handshake's request is all this needs
            exchange.close()
        }
        server.start()
        try {
            val request = Request.Builder().url("ws://127.0.0.1:${server.address.port}/").build()
            relayHttpClient().newWebSocket(request, object : WebSocketListener() {})
            assertEquals("graph-streamer", seen.get(10, TimeUnit.SECONDS))
        } finally {
            server.stop(0)
        }
    }
}
