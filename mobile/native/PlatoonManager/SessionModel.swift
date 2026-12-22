import ClerkKit
import Foundation
import Observation
import PlatoonCore

/// The app's state machine: which screen is showing, and the signed-in
/// account behind it. Everything that can sign the user out goes through here.
@Observable
@MainActor
final class SessionModel {
    enum State {
        /// No Clerk publishable key in this build (project.yml placeholder).
        case notConfigured
        case loading
        case signedOut
        /// Signed in, attached to no unit (`needs_unit`).
        case needsUnit
        /// Signed in, attached to nothing, and the invite presented was not
        /// redeemed; the associated value is `/api/auth/sync`'s `invite_status`.
        case inviteDead(String)
        /// 402: the subscription isn't active.
        case locked
        /// 403 `account_inactive`.
        case inactive
        /// Server or network unreachable after retries. Signed in still.
        case unavailable(String)
        case ready(Me)
    }

    private(set) var state: State = .loading
    /// The caller's subtree, from `GET /api/units`, loaded with the session.
    private(set) var units: [OrgUnit] = []
    /// A message for the sign-in screen after the app signed the user out on
    /// its own (the server refused a session Clerk had just issued). Cleared
    /// by the next sign-in attempt.
    private(set) var notice: String?

    /// True while bootstrap() runs; a second call meanwhile is dropped.
    @ObservationIgnored private var isBootstrapping = false

    static let rejectedSessionNotice =
        "Signed in, but Platoon Manager rejected the session. Try again, or contact support."

    let clerkConfigured: Bool
    let api: APIClient

    init(clerkConfigured: Bool) {
        self.clerkConfigured = clerkConfigured
        self.api = APIClient(tokenProvider: { forceRefresh in
            // Clerk caches the 60-second session token; skipCache forces a
            // new one (used once after a 401, like refreshClerkSession()).
            try await Clerk.shared.auth.getToken(.init(skipCache: forceRefresh))
        })
        if !clerkConfigured { state = .notConfigured }
    }

    // MARK: - Lifecycle

    /// Called once at launch: wait for Clerk to restore any saved session,
    /// then either sign in to the server or show the sign-in screen.
    func start() async {
        guard clerkConfigured else {
            state = .notConfigured
            return
        }
        await waitForClerk()
        if Clerk.shared.session != nil {
            await bootstrap()
        } else {
            state = .signedOut
        }
    }

    /// Called by the sign-in screen once Clerk reports a complete sign-in.
    func didSignIn() async {
        await bootstrap()
    }

    /// `POST /api/auth/sync` (creates or attaches the local user row, exactly
    /// as the web's syncClerkUser() does), then `GET /api/me`, then for an
    /// attached account `GET /api/units`, whose 402 is how a locked account
    /// is found (`/api/me` itself is exempt from the billing gate).
    func bootstrap() async {
        guard !isBootstrapping else { return }
        isBootstrapping = true
        defer { isBootstrapping = false }

        let previous = state
        state = .loading

        // index.html's syncClerkUser(): `if (!activeClerk.user) return null`.
        // Never post a sync without a Clerk user: it would be an empty body.
        await waitForClerk()
        if Task.isCancelled {
            restore(after: previous)
            return
        }
        guard let user = Clerk.shared.user else {
            state = .unavailable("Your account details didn't load. Check your connection and try again.")
            return
        }

        do {
            // The sync answers with the same account JSON as /api/me plus
            // `invite_status` when a presented invite was not redeemed.
            let sync: Me = try await api.post("/api/auth/sync", body: makeSyncBody(user))
            let me: Me = try await api.get("/api/me")
            if me.needsUnit {
                if let inviteStatus = sync.inviteStatus, !inviteStatus.isEmpty {
                    state = .inviteDead(inviteStatus)
                } else {
                    state = .needsUnit
                }
                return
            }
            units = try await api.get("/api/units")
            state = .ready(me)
        } catch is CancellationError {
            restore(after: previous)
        } catch APIError.unauthorized {
            // Clerk signed the user in, but the server refused the token even
            // after a fresh one (e.g. an `azp` it does not accept). Say so
            // instead of dropping them back on sign-in without a word.
            notice = Self.rejectedSessionNotice
            await signOut()
        } catch {
            if let message = await absorb(error) {
                state = .unavailable(message)
            }
        }
    }

    func clearNotice() {
        notice = nil
    }

    /// A cancelled bootstrap must not leave the spinner up for ever: go back
    /// to the screen it started from, or, when that was the spinner itself
    /// (launch), to a screen with a Try again button.
    private func restore(after previous: State) {
        if case .loading = previous {
            state = .unavailable("Loading was interrupted. Try again.")
        } else {
            state = previous
        }
    }

    func signOut() async {
        state = .loading
        if clerkConfigured {
            // ClerkKit signs out on the device even when the request fails,
            // then rethrows; either way this device is signed out.
            try? await Clerk.shared.auth.signOut()
        }
        units = []
        state = .signedOut
    }

    /// Applies the errors that change which screen is showing (401, 402, 403
    /// inactive) and returns nil for those. Anything else comes back as a
    /// message for the current screen to show; it never signs anybody out.
    func absorb(_ error: Error) async -> String? {
        if error is CancellationError { return nil }
        guard let apiError = error as? APIError else { return error.localizedDescription }
        switch apiError {
        case .unauthorized, .noSession:
            await signOut()
            return nil
        case .locked:
            state = .locked
            return nil
        case .inactive:
            state = .inactive
            return nil
        default:
            return apiError.localizedDescription
        }
    }

    // MARK: - Helpers

    /// ClerkKit restores the saved client from the keychain at configure
    /// time and refreshes it from the network. Wait until there is a user,
    /// or until Clerk has loaded and says there is no session (signed out),
    /// or the deadline passes, so neither a saved session nor a sign-in that
    /// has not delivered its user yet is mistaken for something else.
    private func waitForClerk() async {
        let deadline = Date().addingTimeInterval(8)
        while Clerk.shared.user == nil, Date() < deadline, !Task.isCancelled {
            if Clerk.shared.isLoaded, Clerk.shared.session == nil { return }
            try? await Task.sleep(nanoseconds: 100_000_000)
        }
    }

    /// The body index.html's syncClerkUser() sends:
    ///   username  = user.username || primary email || user.id
    ///   email     = primary email or ''
    ///   full_name = user.fullName || [firstName, lastName].filter(Boolean).join(' ')
    /// (Clerk JS's fullName is that same join.) No invite_token: invite links
    /// are opened and accepted on the website in Phase 0.
    private func makeSyncBody(_ user: User) -> SyncBody {
        let email = user.primaryEmailAddress?.emailAddress ?? ""
        // user.id is never empty, so neither is username.
        let username = [user.username, email, user.id]
            .compactMap { $0 }
            .first { !$0.isEmpty } ?? user.id
        let fullName = [user.firstName, user.lastName]
            .compactMap { $0 }
            .filter { !$0.isEmpty }
            .joined(separator: " ")
        return SyncBody(username: username, email: email, fullName: fullName)
    }
}

private struct SyncBody: Encodable {
    let username: String
    let email: String
    let fullName: String

    enum CodingKeys: String, CodingKey {
        case username
        case email
        case fullName = "full_name"
    }
}
