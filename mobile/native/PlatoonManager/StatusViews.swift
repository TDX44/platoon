import SwiftUI

// The full-screen dead ends: locked, inactive, no unit, dead invite, server
// unreachable, and a build without a Clerk key. Each says what happened and
// offers the one or two ways forward.

/// 402. Apple rule: no prices, no plans, no purchase or Stripe links in the
/// app, ever, and no link to the website either: for a locked account the site
/// opens on the pricing screen, which reads as steering to outside payment.
struct LockedView: View {
    @Environment(SessionModel.self) private var session

    var body: some View {
        MessageScreen(
            systemImage: "lock.fill",
            title: "Your subscription isn't active",
            message: "This account can't open the roster right now."
        ) {
            Button("Try again") { Task { await session.bootstrap() } }
                .buttonStyle(PrimaryButtonStyle())
            SignOutButton()
        }
    }
}

/// 403 `account_inactive`. Same words as the web's inactive screen.
struct InactiveView: View {
    @Environment(SessionModel.self) private var session

    var body: some View {
        MessageScreen(
            systemImage: "person.crop.circle.badge.xmark",
            title: "Organization access deactivated",
            message: "An organization owner has deactivated your access. Your account and unit assignment are kept. Ask an owner to reactivate you."
        ) {
            Button("Try again") { Task { await session.bootstrap() } }
                .buttonStyle(PrimaryButtonStyle())
            SignOutButton()
        }
    }
}

/// `needs_unit`: signed in, part of no unit yet. App Review 3.1.1: no link
/// into app.platoonmanager.com from the app (SFSafariViewController does not
/// send the app's user agent, so the site would show billing and pricing);
/// the way forward is said in words.
struct NeedsUnitView: View {
    @Environment(SessionModel.self) private var session

    var body: some View {
        MessageScreen(
            systemImage: "person.3.fill",
            title: "You're not in a unit yet",
            message: "Ask your unit's leader for an invite, or create your unit at app.platoonmanager.com on a computer. Then come back and check again."
        ) {
            Button("Check again") { Task { await session.bootstrap() } }
                .buttonStyle(PrimaryButtonStyle())
            SignOutButton()
        }
    }
}

/// The invite presented at sign-in was not redeemed. Same words as the web
/// (index.html, #inviteDeadEnd), with no link into the site (see above).
///
/// Unreachable for now: `invite_status` only comes back when the sync carries
/// an `invite_token`, and the app does not send one yet (invites are accepted
/// on the website). Kept so the state machine is complete when it does.
struct InviteDeadView: View {
    @Environment(SessionModel.self) private var session

    var body: some View {
        MessageScreen(
            systemImage: "envelope.badge.fill",
            title: "This invite can't be used",
            message: "This invite link has expired or was already used. Ask the leader who sent it for a new one, or create your unit at app.platoonmanager.com on a computer."
        ) {
            Button("Check again") { Task { await session.bootstrap() } }
                .buttonStyle(PrimaryButtonStyle())
            SignOutButton()
        }
    }
}

/// The server or network stayed unreachable through the retries. The user is
/// still signed in; nothing here signs them out unless they ask.
struct UnavailableView: View {
    @Environment(SessionModel.self) private var session
    let message: String

    var body: some View {
        MessageScreen(
            systemImage: "wifi.exclamationmark",
            title: "Can't load Platoon Manager",
            message: message
        ) {
            Button("Try again") { Task { await session.bootstrap() } }
                .buttonStyle(PrimaryButtonStyle())
            SignOutButton()
        }
    }
}

/// A build whose project.yml still holds the placeholder Clerk key.
struct NotConfiguredView: View {
    var body: some View {
        MessageScreen(
            systemImage: "wrench.and.screwdriver.fill",
            title: "App not configured",
            message: "This build has no Clerk publishable key. Set CLERK_PUBLISHABLE_KEY in mobile/native/project.yml, run xcodegen, and build again."
        ) {
            EmptyView()
        }
    }
}

// MARK: - Shared pieces

/// Icon, title, message and a stack of buttons, centred.
struct MessageScreen<Actions: View>: View {
    let systemImage: String
    let title: String
    let message: String
    @ViewBuilder let actions: () -> Actions

    var body: some View {
        // Scrolls: at the largest text sizes it is taller than the phone.
        GeometryReader { space in
            ScrollView {
                VStack(spacing: 16) {
                    Image(systemName: systemImage)
                        .font(.system(size: 48))
                        .foregroundStyle(.secondary)
                        .accessibilityHidden(true)
                    Text(title)
                        .font(.title2.bold())
                        .accessibilityAddTraits(.isHeader)
                    Text(message)
                        .font(.body)
                        .foregroundStyle(.secondary)
                    VStack(spacing: 12) {
                        actions()
                    }
                    .padding(.top, 8)
                }
                .multilineTextAlignment(.center)
                .fixedSize(horizontal: false, vertical: true)
                .padding(24)
                .frame(maxWidth: 480)
                .frame(maxWidth: .infinity, minHeight: space.size.height)
            }
            .scrollBounceBehavior(.basedOnSize)
        }
    }
}

private struct SignOutButton: View {
    @Environment(SessionModel.self) private var session

    var body: some View {
        Button(role: .destructive) { Task { await session.signOut() } } label: {
            Text("Sign out").frame(maxWidth: .infinity, minHeight: 44).contentShape(Rectangle())
        }
    }
}
