# LuminyraPier

Swift 6.2 用户端 SDK，支持 iOS 16、Mac Catalyst 16 和 macOS 13 起的系统。提供WebSocket 用户会话、请求响应、推送和心跳能力，运行时仅依赖系统框架。

## Swift Package Manager

在应用的 `Package.swift` 中引用相邻仓库，再把产品加入应用目标的依赖列表。

```swift
// Package.dependencies
.package(path: "../pier")

// Target.dependencies
.product(name: "LuminyraPier", package: "pier")
```

远程集成使用仓库根地址 `https://github.com/luminyra/pier.git`，选择已包含此客户端的提交或标签。

## 使用

```swift
import Foundation
import LuminyraPier

func send(url: URL, token: @escaping PierClient.AccessToken, command: UInt32, bytes: Data) async throws -> Data {
    let client = try await PierClient.connect(url: url, accessToken: token)
    do {
        let result = try await client.request(command: command, payload: bytes)
        await client.close()
        return result
    } catch {
        await client.close()
        throw error
    }
}
```

回调提供当前用户的访问令牌，不含 `Bearer ` 前缀。不要在应用中嵌入服务密钥。

`PierClient` 为每条连接维护独立的 actor。连接采用 `wss`，只有回环地址允许 `ws`。每个二进制消息承载一个 v1 帧。`connect` 完成认证后才返回，`welcome` 含会话标识和心跳配置，认证和请求默认超时 15 秒。`request` 会匹配回包，`notify` 不等待回包，业务命令号和负载按应用约定提供。

通过 `onPush` 接收 `PierFrame`，用 `setBackground(_:)` 通知前后台切换。令牌更新后调用 `refresh()` 重新读取回调，或显式提供新回调。`onClose` 收到的 `PierClosed` 包含 `shouldReconnect` 和 `needsSignIn`，低层客户端由应用负责重新登录和退避重连。结束时请调用 `await client.close()`。测试可注入实现 `PierSocket` 的传输，其 `close()` 需要唤醒阻塞中的收发操作。

在 Luminyra 工作区中，从本仓库根目录通过 `tug dev run -only pier -- swift test -j 2` 验证，远端需已配置 Swift 6.2。测试使用模拟传输，不访问真实用户数据。

## 自动重连与续期

```swift
let connection = try PierConnection(url: url, accessToken: session.connectionProvider, onEvent: { event in
    switch event {
    case .connected: break  // 首次连接和重连成功后，在此触发业务同步
    case .push(let frame): handle(frame)
    case .stopped(let error): handleStop(error)
    default: break
    }
})
await connection.start()
```

这里的 `session` 是可选依赖 Ward 的 `WardSession`。也可自行提供令牌回调，凭据永久失效时返回 nil。`start()` 不等待连接完成，收到 `.connected` 后才能发起 `request` 或 `notify`。事件回调按序执行，请尽快返回。可用 `try await connection.setBackground(true)` 标记进入后台，重连后自动恢复该状态。

默认每 45 秒调用 `renew`（省略时复用 `accessToken`），根据服务端返回的过期时间调整间隔。网络中断采用带抖动的指数退避，默认上限 30 秒。凭据缺失、身份变更或不可恢复的关闭会停止重连。断开时不会重放未完成请求。退出或切换账号前执行 `await connection.close()`，同时取消续期和退避。
