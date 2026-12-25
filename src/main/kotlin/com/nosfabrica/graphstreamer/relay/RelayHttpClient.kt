package com.nosfabrica.graphstreamer.relay

import okhttp3.OkHttpClient
import java.util.concurrent.TimeUnit

/** Names this service in the relay's logs; OkHttp's default is `okhttp/<version>`. */
const val USER_AGENT = "graph-streamer"

/** The HTTP client under the relay's WebSocket. Every connect and reconnect sends [USER_AGENT]. */
fun relayHttpClient(): OkHttpClient =
    OkHttpClient
        .Builder()
        .connectTimeout(15, TimeUnit.SECONDS)
        .readTimeout(0, TimeUnit.SECONDS) // a live REQ can be quiet for minutes
        .pingInterval(30, TimeUnit.SECONDS)
        // Quartz builds the request from the URL alone, so the header is added here.
        .addInterceptor { chain ->
            chain.proceed(
                chain
                    .request()
                    .newBuilder()
                    .header("User-Agent", USER_AGENT)
                    .build(),
            )
        }.build()
