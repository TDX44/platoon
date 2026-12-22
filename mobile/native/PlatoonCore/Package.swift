// swift-tools-version:5.10
// PlatoonCore: the pure rules and API models of the Platoon Manager iOS app.
// Foundation only (no UIKit/SwiftUI), so it builds and tests on Linux too.
import PackageDescription

let package = Package(
    name: "PlatoonCore",
    platforms: [.iOS(.v17), .macOS(.v14)],
    products: [
        .library(name: "PlatoonCore", targets: ["PlatoonCore"]),
    ],
    targets: [
        .target(name: "PlatoonCore"),
        .testTarget(name: "PlatoonCoreTests", dependencies: ["PlatoonCore"]),
    ]
)
