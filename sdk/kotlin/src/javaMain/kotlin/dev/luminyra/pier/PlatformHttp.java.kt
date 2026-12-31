package dev.luminyra.pier

import io.ktor.client.HttpClient
import io.ktor.client.engine.okhttp.OkHttp

internal actual fun platformHttpClient(): HttpClient = HttpClient(OkHttp) {
    engine { config { retryOnConnectionFailure(false) } }
}
