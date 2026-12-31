package dev.luminyra.pier

import io.ktor.client.HttpClient
import io.ktor.client.engine.darwin.Darwin
import platform.Foundation.NSHTTPCookieAcceptPolicy

internal actual fun platformHttpClient(): HttpClient = HttpClient(Darwin) {
    engine {
        configureSession {
            HTTPCookieStorage = null
            HTTPShouldSetCookies = false
            HTTPCookieAcceptPolicy = NSHTTPCookieAcceptPolicy.NSHTTPCookieAcceptPolicyNever
            URLCache = null
            URLCredentialStorage = null
        }
    }
}
