import Foundation
import PlatoonCore

/// Everything a request can end in other than a decoded value. The cases map
/// one-to-one onto how the web app reacts (mobile/NATIVE_PLAN.md, status codes).
enum APIError: Error, LocalizedError, Equatable {
    /// 401 even after a fresh token: the session is gone. Sign out.
    case unauthorized
    /// No Clerk session to take a token from. Sign out.
    case noSession
    /// 402 `subscription_required`: the account is locked.
    case locked
    /// 403 with `code: account_inactive`.
    case inactive(message: String)
    /// The server could not be reached, or said it can't answer now. A write
    /// that ends here was certainly not saved. Never sign out.
    case unavailable
    /// A write went out and no usable answer came back: it may or may not have
    /// been saved. Never sent again automatically.
    case outcomeUnknown
    /// 429 the client did not wait out itself.
    case rateLimited(retryAfter: TimeInterval?)
    /// 409 `mark_changed`: another leader changed a soldier on the check first.
    /// Nothing was written.
    case markChanged(CheckMarkChanged)
    /// Any other error status, carrying the server's `{"error", "field"}`.
    case server(status: Int, message: String, field: String?)
    /// A 2xx whose body did not match the model.
    case decoding(String)

    var errorDescription: String? {
        switch self {
        case .unauthorized, .noSession:
            return "You've been signed out. Sign in again."
        case .locked:
            return "This account's subscription isn't active."
        case .inactive(let message):
            return message
        case .unavailable:
            return "Can't reach the server. Check your connection and try again."
        case .outcomeUnknown:
            return "The connection dropped before the server answered."
        case .rateLimited(let retryAfter):
            if let retryAfter { return "Too many requests. Try again in \(Int(retryAfter.rounded(.up))) seconds." }
            return "Too many requests. Try again in a moment."
        case .markChanged(let now):
            return "\(checkChangedText(now.entries))."
        case .server(_, let message, _):
            return message
        case .decoding(let detail):
            return "The server sent something the app didn't understand. (\(detail))"
        }
    }
}

/// How requests leave the app. URLSession in the real app; the demo server
/// (Debug builds only) answers from memory instead.
protocol Transport: Sendable {
    func reply(to request: URLRequest) async throws -> (Data, URLResponse)
}

extension URLSession: Transport {
    /// Rosters, phone numbers and addresses are kept in memory only.
    /// `URLSession.shared` writes answers to a cache on disk.
    static let inMemory: URLSession = {
        let config = URLSessionConfiguration.ephemeral
        config.urlCache = nil
        return URLSession(configuration: config)
    }()

    func reply(to request: URLRequest) async throws -> (Data, URLResponse) {
        try await data(for: request)
    }
}
