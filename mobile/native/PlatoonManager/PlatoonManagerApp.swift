import ClerkKit
import SwiftUI

@main
struct PlatoonManagerApp: App {
    @State private var session: SessionModel

    init() {
        // Clerk is configured once, at launch, before anything touches
        // Clerk.shared (ClerkKit asserts otherwise). No key, no Clerk: the
        // session model then shows the "not configured" screen.
        var configured = false
        if let key = AppConfig.clerkPublishableKey {
            Clerk.configure(publishableKey: key)
            configured = true
        }
        _session = State(initialValue: SessionModel(clerkConfigured: configured))
    }

    var body: some Scene {
        WindowGroup {
            RootView()
                .environment(session)
                .task { await session.start() }
                .onOpenURL { url in
                    // Clerk callback links (com.platoonmanager.app://...).
                    guard session.clerkConfigured else { return }
                    Task { _ = try? await Clerk.shared.handle(url) }
                }
        }
    }
}
