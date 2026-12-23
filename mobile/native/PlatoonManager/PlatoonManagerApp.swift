import ClerkKit
import SwiftUI

@main
struct PlatoonManagerApp: App {
    @State private var session: SessionModel

    init() {
        #if DEBUG
        // Demo mode and the unit tests: invented people in memory. Clerk is
        // never configured and nothing goes over the network.
        if let demo = Demo.fromLaunch() {
            _session = State(initialValue: demo.session)
            return
        }
        #endif
        // Earlier builds kept the server's answers in this cache, on disk.
        URLCache.shared.removeAllCachedResponses()
        // Clerk is configured once, at launch, before anything touches
        // Clerk.shared (ClerkKit asserts otherwise). No key, no Clerk: the
        // session model then shows the "not configured" screen.
        var configured = false
        if let key = AppConfig.clerkPublishableKey {
            Clerk.configure(publishableKey: key)
            configured = true
        }
        _session = State(initialValue: SessionModel(auth: ClerkAuth(isConfigured: configured)))
    }

    var body: some Scene {
        WindowGroup {
            RootView()
                .environment(session)
                .task { await session.start() }
                .onOpenURL { url in
                    // Clerk callback links (com.platoonmanager.app://...).
                    guard session.auth is ClerkAuth, session.auth.isConfigured else { return }
                    Task { _ = try? await Clerk.shared.handle(url) }
                }
        }
    }
}
