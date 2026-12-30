// swift-tools-version: 6.2
import PackageDescription

// SwiftPM 支持从仓库根目录或 clients/apple 引用同一份清单。
let apple = Context.packageDirectory.hasSuffix("/clients/apple") ? "" : "clients/apple/"

let package = Package(
    name: "LuminyraPier",
    platforms: [.iOS(.v16), .macCatalyst(.v16), .macOS(.v13)],
    products: [.library(name: "LuminyraPier", targets: ["LuminyraPier"])],
    targets: [
        .target(name: "LuminyraPier", path: apple + "Sources/LuminyraPier"),
        .testTarget(name: "LuminyraPierTests", dependencies: ["LuminyraPier"],
                    path: apple + "Tests/LuminyraPierTests"),
    ],
    swiftLanguageModes: [.v6]
)
