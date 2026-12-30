// swift-tools-version: 6.2
import PackageDescription

// SwiftPM 支持从仓库根目录或 sdk/swift 引用同一份清单。
let swift = Context.packageDirectory.hasSuffix("/sdk/swift") ? "" : "sdk/swift/"

let package = Package(
    name: "LuminyraPier",
    platforms: [.iOS(.v16), .macCatalyst(.v16), .macOS(.v13)],
    products: [.library(name: "LuminyraPier", targets: ["LuminyraPier"])],
    targets: [
        .target(name: "LuminyraPier", path: swift + "Sources/LuminyraPier"),
        .testTarget(name: "LuminyraPierTests", dependencies: ["LuminyraPier"],
                    path: swift + "Tests/LuminyraPierTests"),
    ],
    swiftLanguageModes: [.v6]
)
