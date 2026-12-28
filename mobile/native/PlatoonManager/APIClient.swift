import Foundation
import PlatoonCore
import UIKit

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
    private let transport: any Transport

    /// Plain decoder on purpose: every PlatoonCore model maps its snake_case
    /// keys with explicit CodingKeys, which `.convertFromSnakeCase` would break.
    let decoder: JSONDecoder = JSONDecoder()
    private let encoder: JSONEncoder = JSONEncoder()

    /// Waits between retries of an unavailable server (5xx, offline).
    private let backoffSeconds: [Double]
    /// The longest Retry-After the client waits out by itself before giving
    /// the 429 to the caller.
    private static let maxAutoRetryAfter: Double = 10
    /// How long the server may be silent, unless a request says otherwise.
    nonisolated static let timeout: TimeInterval = 30

    init(baseURL: URL = AppConfig.apiBaseURL,
         transport: any Transport = URLSession.inMemory,
         backoffSeconds: [Double] = [1, 2, 4],
         tokenProvider: @escaping TokenProvider) {
        self.backoffSeconds = backoffSeconds
        self.baseURL = baseURL
        self.transport = transport
        self.tokenProvider = tokenProvider
    }

    /// A read, repeated through a short outage. `retrying: false` answers at
    /// once instead, for a read a write is waiting on.
    func get<T: Decodable>(_ path: String, query: [URLQueryItem] = [], retrying: Bool = true,
                           as type: T.Type = T.self) async throws -> T {
        let (data, _) = try await send(method: "GET", path: path, query: query, body: nil,
                                       policy: retrying ? .read : .readOnce)
        return try decode(type, from: data)
    }

    /// `POST /api/auth/sync` and nothing else: the one write that is safe to
    /// repeat blindly (it makes the account row exist).
    func sync<T: Decodable, Body: Encodable>(_ path: String, body: Body, as type: T.Type = T.self) async throws -> T {
        let (data, _) = try await send(method: "POST", path: path, query: [], body: try encoder.encode(body), policy: .read)
        return try decode(type, from: data)
    }

    /// A write. It is sent once: if no usable answer comes back it throws
    /// `.outcomeUnknown` and the caller has to look before anybody tries again.
    /// Also answers with the status, which tells a new booking (201) from one
    /// that was already there (200).
    @discardableResult
    func write<T: Decodable, Body: Encodable>(_ method: String, _ path: String, body: Body?,
                                              as type: T.Type = T.self) async throws -> (value: T, status: Int) {
        let payload = try body.map { try encoder.encode($0) }
        // Tick the last soldier, pocket the phone: let the request finish.
        let grace = BackgroundGrace()
        defer { grace.end() }
        let (data, status) = try await send(method: method, path: path, query: [], body: payload, policy: .write)
        do {
            return (try decode(type, from: data), status)
        } catch {
            // It was a 2xx, so something was saved; what, nobody knows.
            throw APIError.outcomeUnknown
        }
    }

    /// A POST that costs money each time it is answered: one request, whatever
    /// happens to it. It starts with a fresh token, so that not even a stale one
    /// makes a second. It writes nothing, so a lost answer needs no looking up.
    func once<T: Decodable, Body: Encodable>(_ path: String, body: Body, timeout: TimeInterval = APIClient.timeout,
                                             as type: T.Type = T.self) async throws -> T {
        let payload = try encoder.encode(body)
        let grace = BackgroundGrace()
        defer { grace.end() }
        let (data, _) = try await send(method: "POST", path: path, query: [], body: payload, policy: .once, timeout: timeout)
        return try decode(type, from: data)
    }

    // MARK: - Internals

    /// What to do when the server can't be reached.
    private enum Policy {
        /// Repeat through a short outage.
        case read
        /// Fail at once.
        case readOnce
        /// Never repeat once it may have arrived.
        case write
        /// Never repeat, for any reason.
        case once
    }

    /// Failures from before a request could have left the phone.
    private static let neverSent: Set<URLError.Code> = [
        .notConnectedToInternet, .cannotFindHost, .dnsLookupFailed, .cannotConnectToHost,
        .internationalRoamingOff, .dataNotAllowed, .callIsActive,
    ]

    private func decode<T: Decodable>(_ type: T.Type, from data: Data) throws -> T {
        do {
            return try decoder.decode(type, from: data)
        } catch {
            throw APIError.decoding(String(describing: error))
        }
    }

    private func makeRequest(method: String, path: String, query: [URLQueryItem], body: Data?, token: String,
                             timeout: TimeInterval) throws -> URLRequest {
        guard var components = URLComponents(url: baseURL, resolvingAgainstBaseURL: false) else {
            throw APIError.unavailable
        }
        components.path = path
        components.queryItems = query.isEmpty ? nil : query
        guard let url = components.url else { throw APIError.unavailable }

        var request = URLRequest(url: url)
        request.httpMethod = method
        request.timeoutInterval = timeout
        // A roster out of a cache is a roster that lies.
        request.cachePolicy = .reloadIgnoringLocalCacheData
        request.setValue("Bearer \(token)", forHTTPHeaderField: "Authorization")
        request.setValue("application/json", forHTTPHeaderField: "Accept")
        if let body {
            request.httpBody = body
            request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        }
        return request
    }

    private func send(method: String, path: String, query: [URLQueryItem], body: Data?,
                      policy: Policy, timeout: TimeInterval = APIClient.timeout) async throws -> (Data, Int) {
        var refreshedToken = policy == .once
        var unavailableRetries = 0
        var waitedOutRateLimit = false

        // Waits out one backoff step, or reports that the steps are used up.
        func backoff() async throws -> Bool {
            guard policy != .readOnce, policy != .once, unavailableRetries < backoffSeconds.count else { return false }
            let seconds = backoffSeconds[unavailableRetries]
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
                if policy != .write, try await backoff() { continue }
                throw APIError.unavailable
            }
            guard let token, !token.isEmpty else { throw APIError.noSession }

            let request = try makeRequest(method: method, path: path, query: query, body: body, token: token, timeout: timeout)
            let data: Data
            let http: HTTPURLResponse
            do {
                let (responseData, response) = try await transport.reply(to: request)
                guard let httpResponse = response as? HTTPURLResponse else { throw URLError(.badServerResponse) }
                data = responseData
                http = httpResponse
            } catch {
                if policy == .write {
                    // No repeat even when it never left: the leader is looking
                    // at an unsaved row and should hear about it now.
                    let code = (error as? URLError)?.code
                    throw code.map(Self.neverSent.contains) == true ? APIError.unavailable : .outcomeUnknown
                }
                if error is CancellationError || (error as? URLError)?.code == .cancelled { throw CancellationError() }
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
                if isJSON { return (data, status) }
                if policy == .write { throw APIError.outcomeUnknown }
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
                if policy != .once, !waitedOutRateLimit, let wait, wait <= Self.maxAutoRetryAfter {
                    waitedOutRateLimit = true
                    try await Task.sleep(nanoseconds: UInt64(max(wait, 0) * 1_000_000_000))
                    continue
                }
                throw APIError.rateLimited(retryAfter: wait)

            case 500...:
                // 503 is Clerk or the server briefly unreachable; 502/504 are
                // the tunnel during a deploy. Retry, never sign out.
                //
                // For a write it matters who is talking. JSON is the app's own
                // answer: a 503 is given before a route runs and a 500 rolls the
                // transaction back, so nothing was saved. Anything else is the
                // tunnel, which can't say whether the app got the request.
                if policy == .write {
                    guard isJSON else { throw APIError.outcomeUnknown }
                    if status != 503 { throw serverError(status, data, isJSON: isJSON) }
                }
                if policy == .once, isJSON { throw serverError(status, data, isJSON: true) }
                if try await backoff() { continue }
                throw APIError.unavailable

            default:
                throw serverError(status, data, isJSON: isJSON)
            }
        }
    }

    private func serverError(_ status: Int, _ data: Data, isJSON: Bool) -> APIError {
        let body = isJSON ? try? decoder.decode(APIErrorBody.self, from: data) : nil
        if status == 409, body?.error == "mark_changed", let now = try? decoder.decode(CheckMarkChanged.self, from: data) {
            return .markChanged(now)
        }
        // With a `message`, `error` is only a code. An empty `error`
        // (PlatoonCore decodes a missing one as "") is no message at all: fall
        // back to the generic one.
        let message = [body?.message, body?.error].compactMap { $0?.trimmingCharacters(in: .whitespacesAndNewlines) }
            .first { !$0.isEmpty }
        if status == 403, body?.code == "account_inactive" {
            return .inactive(message: message
                ?? "Your account has been deactivated. Ask an organization owner to reactivate it.")
        }
        return .server(status: status,
                       message: message ?? HTTPURLResponse.localizedString(forStatusCode: status).capitalized,
                       field: body?.field)
    }

    /// Retry-After in seconds. The server only ever sends a whole number of
    /// seconds; an HTTP-date is not parsed and counts as absent.
    private static func retryAfter(_ response: HTTPURLResponse) -> TimeInterval? {
        guard let raw = response.value(forHTTPHeaderField: "Retry-After") else { return nil }
        return TimeInterval(raw.trimmingCharacters(in: .whitespaces))
    }
}

/// Keeps the app running for the few seconds a write needs after it is
/// backgrounded. Suspended half way, the write's outcome would be unknown.
@MainActor
private final class BackgroundGrace {
    private var id = UIBackgroundTaskIdentifier.invalid

    init() {
        id = UIApplication.shared.beginBackgroundTask { [weak self] in
            MainActor.assumeIsolated { self?.end() }
        }
    }

    func end() {
        guard id != .invalid else { return }
        UIApplication.shared.endBackgroundTask(id)
        id = .invalid
    }
}
