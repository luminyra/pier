# Pier for Kotlin, Android and iOS

Connect to Pier over a binary WebSocket for RPC and server push.

## Local integration

This Kotlin Multiplatform library runs on the JVM, Android 8 (API 26) or newer, and iOS on arm64 devices and simulators. It is built with JDK 17, Kotlin 2.5.0, Ktor 3.6.3 and Android Gradle Plugin 9.5.3, so the build needs the Android SDK, also for a JVM app. Add the build in `settings.gradle.kts`, adjusting the path to your checkout.

```kotlin
includeBuild("../pier/sdk/kotlin") { name = "luminyra-pier" }
```

Keep the name, which tells the SDKs of different services apart. In the module's `build.gradle.kts`, use the local dependency with Google's Maven repository and Maven Central enabled. In a multiplatform module it belongs to `commonMain`.

```kotlin
dependencies {
    implementation("dev.luminyra:luminyra-pier:local")
}
```

An Android app needs compile SDK 37 or newer. If its root project already selects Kotlin 2.5.0, keep that setting. Otherwise, the `apply false` declaration updates the Kotlin compiler used by Android Gradle Plugin 9.5.3 so it can read the SDK's metadata.

```kotlin
plugins {
    id("com.android.application") version "9.5.3"
    kotlin("jvm") version "2.5.0" apply false
}

android {
    compileSdk { version = release(37) { minorApiLevel = 1 } }
    defaultConfig { minSdk = 26 }
    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
    }
}
```

Android apps need `android.permission.INTERNET`. Use the WSS endpoint for your deployment. Cleartext is allowed only on loopback. The suspending token provider supplies the current user access token without a Bearer prefix. Never embed service keys in an app.

```kotlin
import dev.luminyra.pier.*

suspend fun example(endpoint: String, token: suspend () -> String?, command: Int, payload: ByteArray): ByteArray {
    val client = PierClient.connect(endpoint, token)
    return client.use { it.request(command, payload) }
}
```

For a long-lived connection, retain the client and call `close()` when the session ends. `connect` awaits the server welcome and starts the heartbeat. Pass `onPush` and `onClose` callbacks that return quickly. Commands and IDs use the raw bits of a 32-bit integer. The connection uses the WebSocket of the platform: OkHttp on the JVM and Android, URLSession on iOS. A Ktor `HttpClient` of your own must not have the `HttpCookies` or `HttpRedirect` plugin installed.
Use `notify` for one-way messages, `setBackground` for lifecycle changes and `refresh` after rotating the user token. `PierError.code` identifies a rejected or timed-out request. On `PierClosed`, check `needsSignIn` and `shouldReconnect` before reconnecting. An interrupted request may already have run.

## Managed connection

Run `PierSession` in a coroutine scoped to one signed-in identity. This example uses a Ward session called `ward` and an optional Lark subscriber called `live`. The integrations use callbacks and require no SDK dependencies inside Pier.

```kotlin
val pier = PierSession(
    endpoint, ward::accessToken,
    expiresAtMs = { ward.expiresAtMs },
    renew = { ward.refresh()?.accessToken },
    onPush = { live.offer(it.command, it.payload) },
)
val closed = pier.run { live.catchUp() }
```

`run` authenticates, calls the connected callback on each successful connection and retries recoverable close reasons with randomized exponential backoff. `connection` exposes the current socket while connected. An expired-token close forces renewal before reconnecting. Provide expiry in Unix milliseconds to enable proactive renewal and a `renew` callback that updates the token provider with a later expiry. A rejected credential or a failed provider propagates to the caller.

Check the returned `PierClosed` for permanent closure. Cancel and join the job before changing users. Cancellation closes the socket and stops renewal and backoff. The SDK never replays interrupted requests.

## Tests

From the Luminyra workspace root run `tug dev run -C pier/sdk/kotlin -- gradle test`. Tests use a simulated transport and local sockets, and require no credentials. On a Mac, `gradle iosSimulatorArm64Test` runs them on an iOS simulator, and `-Pios.simulator=<name>` on one that has already started.
