import Foundation
import PlatoonCore

/// Everything a request can end in other than a decoded value. The cases map
/// one-to-one onto how the web app reacts (mobile/NATIVE_PLAN.md, status codes).
enum APIError: Error, LocalizedError {
    /// 401 even after a fresh token: the session is gone. Sign out.
    case unauthorized
    /// No Clerk session to take a token from. Sign out.
    case noSession
    /// 402 `subscription_required`: the account is locked.
    case locked
    /// 403 with `code: account_inactive`.
    case inactive(message: String)
    /// 5xx, a non-JSON body, or no network, after the retries. Never sign out.
    case unavailable
    /// 429 the client did not wait out itself.
    case rateLimited(retryAfter: TimeInterval?)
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
        case .rateLimited(let retryAfter):
            if let retryAfter { return "Too many requests. Try again in \(Int(retryAfter.rounded(.up))) seconds." }
            return "Too many requests. Try again in a moment."
        case .server(_, let message, _):
            return message
        case .decoding(let detail):
            return "The server sent something the app didn't understand. (\(detail))"
        }
    }
}

/// The app's only way to the Platoon Manager API: `Authorization: Bearer
/// <Clerk session token>` (server.py's `_get_session_token()` reads that
/// header before the cookie), JSON in and out, and the web app's rules for
/// 401 / 402 / 403 / 429 / 5xx.
@MainActor
final class APIClient {
    /// Returns the current Clerk session token, or nil when signed out.
    /// `forceRefresh` skips Clerk's token cache (used once after a 401).
    typealias TokenProvider = @MainActor (_ forceRefresh: Bool) async throws -> String?

    let baseURL: URL
    private let tokenProvider: TokenProvider
    private let urlSession: URLSession

    /// Plain decoder on purpose: every PlatoonCore model maps its snake_case
    /// keys with explicit CodingKeys, which `.convertFromSnakeCase` would break.
    let decoder: JSONDecoder = JSONDecoder()
    private let encoder: JSONEncoder = JSONEncoder()

    /// Waits between retries of an unavailable server (5xx, offline).
    private static let backoffSeconds: [Double] = [1, 2, 4]
    /// The longest Retry-After the client waits out by itself before giving
    /// the 429 to the caller.
    private static let maxAutoRetryAfter: Double = 10

    init(baseURL: URL = AppConfig.apiBaseURL,
         urlSession: URLSession = .shared,
         tokenProvider: @escaping TokenProvider) {
        self.baseURL = baseURL
        self.urlSession = urlSession
        self.tokenProvider = tokenProvider
    }

    func get<T: Decodable>(_ path: String, query: [URLQueryItem] = [], as type: T.Type = T.self) async throws -> T {
        let data = try await send(method: "GET", path: path, query: query, body: nil)
        return try decode(type, from: data)
    }

    func post<T: Decodable, Body: Encodable>(_ path: String, body: Body, as type: T.Type = T.self) async throws -> T {
        let payload = try encoder.encode(body)
        let data = try await send(method: "POST", path: path, query: [], body: payload)
        return try decode(type, from: data)
    }

    // MARK: - Internals

    private func decode<T: Decodable>(_ type: T.Type, from data: Data) throws -> T {
        do {
            return try decoder.decode(type, from: data)
        } catch {
            throw APIError.decoding(String(describing: error))
        }
    }

    private func makeRequest(method: String, path: String, query: [URLQueryItem], body: Data?, token: String) throws -> URLRequest {
        guard var components = URLComponents(url: baseURL, resolvingAgainstBaseURL: false) else {
            throw APIError.unavailable
        }
        components.path = path
        components.queryItems = query.isEmpty ? nil : query
        guard let url = components.url else { throw APIError.unavailable }

        var request = URLRequest(url: url)
        request.httpMethod = method
        request.timeoutInterval = 30
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        request.setValue("application/json", forHTTPHeaderField: "Accept")
        if let body {
            request.httpBody = body
            request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        }
        return request
    }

    private func send(method: String, path: String, query: [URLQueryItem], body: Data?) async throws -> Data {
        var refreshedToken = false
        var unavailableRetries = 0
        var waitedOutRateLimit = false

        // Waits out one backoff step, or reports that the steps are used up.
        func backoff() async throws -> Bool {
            guard unavailableRetries < Self.backoffSeconds.count else { return false }
            let seconds = Self.backoffSeconds[unavailableRetries]
            unavailableRetries += 1
            try await Task.sleep(nanoseconds: UInt64(seconds * 1_000_000_000))
            return true
        }

        while true {
            try Task.checkCancellation()

            // Clerk unreachable while fetching a token is "the network is
            // down", not "signed out": back off like a 503.
            let token: String?
            do {
                token = try await tokenProvider(refreshedToken)
            } catch is CancellationError {
                throw CancellationError()
            } catch {
                if try await backoff() { continue }
                throw APIError.unavailable
            }
            guard let token, !token.isEmpty else { throw APIError.noSession }

            let request = try makeRequest(method: method, path: path, query: query, body: body, token: token)
            let data: Data
            let http: HTTPURLResponse
            do {
                let (responseData, response) = try await urlSession.data(for: request)
                guard let httpResponse = response as? HTTPURLResponse else { throw URLError(.badServerResponse) }
                data = responseData
                http = httpResponse
            } catch is CancellationError {
                throw CancellationError()
            } catch let error as URLError where error.code == .cancelled {
                throw CancellationError()
            } catch {
                // Offline, DNS, timeout, TLS: the server is unreachable.
                if try await backoff() { continue }
                throw APIError.unavailable
            }

            let contentType = http.value(forHTTPHeaderField: "Content-Type") ?? ""
            let isJSON = contentType.contains("application/json")
            let status = http.statusCode

            switch status {
            case 200..<300:
                // A 2xx that is not JSON is the tunnel or a proxy talking, not
                // the app (the web client treats it the same way).
                if isJSON { return data }
                if try await backoff() { continue }
                throw APIError.unavailable

            case 401:
                // Clerk tokens live 60 seconds; a cached one can be stale.
                // Take a fresh one and resend once, then give up.
                if !refreshedToken {
                    refreshedToken = true
                    continue
                }
                throw APIError.unauthorized

            case 402:
                throw APIError.locked

            case 429:
                let wait = Self.retryAfter(http)
                if !waitedOutRateLimit, let wait, wait <= Self.maxAutoRetryAfter {
                    waitedOutRateLimit = true
                    try await Task.sleep(nanoseconds: UInt64(max(wait, 0) * 1_000_000_000))
                    continue
                }
                throw APIError.rateLimited(retryAfter: wait)

            case 500...:
                // 503 is Clerk or the server briefly unreachable; 502/504 are
                // the tunnel during a deploy. Retry, never sign out.
                if try await backoff() { continue }
                throw APIError.unavailable

            default:
                var errorBody: APIErrorBody?
                if isJSON {
                    errorBody = try? decoder.decode(APIErrorBody.self, from: data)
                }
                // An empty `error` (PlatoonCore decodes a missing one as "")
                // is no message at all: fall back to the generic one.
                let serverMessage = errorBody.map { $0.error.trimmingCharacters(in: .whitespacesAndNewlines) }
                    .flatMap { $0.isEmpty ? nil : $0 }
                if status == 403, errorBody?.code == "account_inactive" {
                    throw APIError.inactive(message: serverMessage
                        ?? "Your account has been deactivated. Ask an organization owner to reactivate it.")
                }
                throw APIError.server(
                    status: status,
                    message: serverMessage ?? HTTPURLResponse.localizedString(forStatusCode: status).capitalized,
                    field: errorBody?.field)
            }
        }
    }

    /// Retry-After in seconds. The server only ever sends a whole number of
    /// seconds; an HTTP-date is not parsed and counts as absent.
    private static func retryAfter(_ response: HTTPURLResponse) -> TimeInterval? {
        guard let raw = response.value(forHTTPHeaderField: "Retry-After") else { return nil }
        return TimeInterval(raw.trimmingCharacters(in: .whitespaces))
    }
}
