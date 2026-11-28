// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "ZeroTrack",
    platforms: [.iOS(.v14), .macOS(.v12)],
    products: [
        .library(name: "ZeroTrack", targets: ["ZeroTrack"]),
    ],
    targets: [
        .target(
            name: "ZeroTrack",
            path: "Sources/ZeroTrack"
        ),
    ]
)
