#if DEBUG
import Foundation
import PlatoonCore
import SwiftUI

/// Demo mode: the whole app over an invented company held in memory. Debug
/// builds only (this folder is inside #if DEBUG), and only when asked for:
///
///   -demo                     a company with platoons and squads
///   -demo-roster <name>       company (default) | single | empty
///   -demo-fail <fault>        offline | 500 | 502 | lost | 409 | 402 | 429 | 503 | inactive
///   -demo-fail-on <what>      writes (default) | reads | all | patchy (every third
///                             write) | reports (only saving a report) | quick (only
///                             quick add and quick mark) | marks (only marks on a
///                             full accountability check)
///   -demo-no-quick            an account without quick add and quick mark
///   -demo-no-email            an account without an email address
///   -demo-slow                every answer takes a second and a half
///   -demo-check               a full accountability check under way
///   -demo-squad-check         one under way on 1st Squad only
///
/// The same faults can be switched while it runs, from the account menu.
@MainActor
final class Demo {
    let server: DemoServer
    let session: SessionModel
    /// The one the app was launched with; the account menu's switches act on it.
    private(set) static var running: Demo?

    /// What the phone remembers is as made up as the server, and as short-lived:
    /// it never touches what the real app stored. A test passes one in to keep it.
    static func freshDefaults(_ name: String = "demo.invalid") -> UserDefaults {
        let defaults = UserDefaults(suiteName: name)!
        defaults.removePersistentDomain(forName: name)
        return defaults
    }

    init(_ roster: DemoData.Roster = .company, defaults: UserDefaults? = nil, account: Int = 1,
         clock: @escaping @Sendable () -> Date = { Date() }) {
        server = DemoServer(roster, clock: clock)
        server.accountId = account
        // `.invalid` never resolves, should a request ever get past the stub.
        session = SessionModel(auth: DemoAuth(), transport: server, baseURL: URL(string: "https://demo.invalid")!,
                               backoffSeconds: [0.2, 0.3], defaults: defaults ?? Self.freshDefaults(), clock: clock)
    }

    static func fromLaunch() -> Demo? {
        let info = ProcessInfo.processInfo
        // A unit test bundle needs a host app; it must not be one that starts
        // Clerk and talks to production.
        let hostingTests = info.environment["XCTestConfigurationFilePath"] != nil
        guard info.arguments.contains("-demo") || hostingTests else { return nil }
        func value(_ name: String) -> String? {
            info.arguments.firstIndex(of: name).flatMap { info.arguments.indices.contains($0 + 1) ? info.arguments[$0 + 1] : nil }
        }
        let demo = Demo(value("-demo-roster").flatMap(DemoData.Roster.init) ?? .company)
        demo.server.fault = value("-demo-fail").flatMap(DemoServer.Fault.init)
        demo.server.faultOn = value("-demo-fail-on").flatMap(DemoServer.FaultScope.init) ?? .writes
        demo.server.offersQuickAdd = !info.arguments.contains("-demo-no-quick")
        if info.arguments.contains("-demo-no-email") { demo.server.notifications.email = "" }
        if info.arguments.contains("-demo-check") { demo.server.seedOpenCheck() }
        if info.arguments.contains("-demo-squad-check") { demo.server.seedSquadCheck() }
        demo.server.delay = info.arguments.contains("-demo-slow") ? 1.5 : 0.15
        running = demo
        return demo
    }
}

@MainActor
final class DemoAuth: AuthProvider {
    let isConfigured = true
    func hasSession() async -> Bool { true }
    func account() async -> SyncBody? { SyncBody(username: "demo", email: "demo@demo.invalid", fullName: "Demo Leader") }
    func token(forceRefresh: Bool) async throws -> String? { "demo" }
    func signOut() async {}
}

struct DemoSignedOutView: View {
    @Environment(SessionModel.self) private var session

    var body: some View {
        MessageScreen(systemImage: "person.crop.circle.dashed", title: "Signed out of the demo",
                      message: "The real app shows the sign-in screen here.") {
            Button("Start again") { Task { await session.bootstrap() } }.buttonStyle(.borderedProminent)
        }
    }
}

/// Failure switches in the account menu, so a demo can go wrong on purpose.
struct DemoMenu: View {
    var body: some View {
        if let server = Demo.running?.server {
            Section("Demo: make it fail") {
                Picker("Failure", selection: Binding(get: { server.fault }, set: { server.fault = $0 })) {
                    Text("Nothing").tag(DemoServer.Fault?.none)
                    ForEach(DemoServer.Fault.allCases, id: \.self) { Text($0.rawValue).tag(Optional($0)) }
                }
                Picker("On", selection: Binding(get: { server.faultOn }, set: { server.faultOn = $0 })) {
                    ForEach(DemoServer.FaultScope.allCases, id: \.self) { Text($0.rawValue).tag($0) }
                }
            }
            .pickerStyle(.menu)
        }
    }
}
#endif
