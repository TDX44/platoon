import SwiftUI

/// One screen per session state; SessionModel decides which.
struct RootView: View {
    @Environment(SessionModel.self) private var session

    var body: some View {
        switch session.state {
        case .notConfigured:
            NotConfiguredView()
        case .loading:
            ProgressView()
                .controlSize(.large)
                .frame(maxWidth: .infinity, maxHeight: .infinity)
        case .signedOut:
            #if DEBUG
            if session.auth is DemoAuth { DemoSignedOutView() } else { SignInView() }
            #else
            SignInView()
            #endif
        case .needsUnit:
            NeedsUnitView()
        case .inviteDead:
            InviteDeadView()
        case .locked:
            LockedView()
        case .inactive:
            InactiveView()
        case .unavailable(let message):
            UnavailableView(message: message)
        case .ready(let me):
            MainView(me: me, units: session.units)
        }
    }
}
