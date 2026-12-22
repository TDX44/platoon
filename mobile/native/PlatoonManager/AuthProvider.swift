import ClerkKit
import Foundation

/// Who is signed in, and the token that proves it. Clerk in the real app; the
/// demo account in a Debug build's demo mode, which never touches Clerk.
@MainActor
protocol AuthProvider: AnyObject {
    /// False when the build has no Clerk key.
    var isConfigured: Bool { get }
    /// Waits for a saved session to be restored, then says whether there is one.
    func hasSession() async -> Bool
    /// What `POST /api/auth/sync` sends about the account, or nil while the
    /// account's details have not loaded.
    func account() async -> SyncBody?
    func token(forceRefresh: Bool) async throws -> String?
    func signOut() async
}

/// The body index.html's syncClerkUser() sends:
///   username  = user.username || primary email || user.id
///   email     = primary email or ''
///   full_name = user.fullName || [firstName, lastName].filter(Boolean).join(' ')
/// (Clerk JS's fullName is that same join.) No invite_token: invite links are
/// opened and accepted on the website for now.
struct SyncBody: Encodable {
    let username: String
    let email: String
    let fullName: String

    enum CodingKeys: String, CodingKey {
        case username
        case email
        case fullName = "full_name"
    }
}

@MainActor
final class ClerkAuth: AuthProvider {
    let isConfigured: Bool

    init(isConfigured: Bool) { self.isConfigured = isConfigured }

    func hasSession() async -> Bool {
        await waitForClerk()
        return Clerk.shared.session != nil
    }

    func account() async -> SyncBody? {
        await waitForClerk()
        guard let user = Clerk.shared.user else { return nil }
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

    func token(forceRefresh: Bool) async throws -> String? {
        // Clerk caches the 60-second session token; skipCache forces a new one
        // (used once after a 401, like refreshClerkSession()).
        try await Clerk.shared.auth.getToken(.init(skipCache: forceRefresh))
    }

    func signOut() async {
        guard isConfigured else { return }
        // ClerkKit signs out on the device even when the request fails, then
        // rethrows; either way this device is signed out.
        try? await Clerk.shared.auth.signOut()
    }

    /// ClerkKit restores the saved client from the keychain at configure time
    /// and refreshes it from the network. Wait until there is a user, or until
    /// Clerk has loaded and says there is no session (signed out), or the
    /// deadline passes, so neither a saved session nor a sign-in that has not
    /// delivered its user yet is mistaken for something else.
    private func waitForClerk() async {
        let deadline = Date().addingTimeInterval(8)
        while Clerk.shared.user == nil, Date() < deadline, !Task.isCancelled {
            if Clerk.shared.isLoaded, Clerk.shared.session == nil { return }
            try? await Task.sleep(nanoseconds: 100_000_000)
        }
    }
}
