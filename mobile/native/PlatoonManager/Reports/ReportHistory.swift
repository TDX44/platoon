import Foundation
import Observation
import PlatoonCore

/// The saved reports of `/api/reports`: `saveToHistory()` and `openHistory()`.
/// One row per distinct text, per unit and duty day, remembered per account.
@Observable
@MainActor
final class ReportHistory {
    enum State: Equatable {
        /// Not sent. Showing, copying or sharing it will.
        case notSaved
        case saving
        case saved
        /// Certainly not saved; the next copy or share tries again.
        case failed(String)
        /// Sent, and no answer came. Only the leader sends it again.
        case unsure
    }

    private unowned let session: SessionModel
    /// What happened since the app started; the log on the phone knows the rest.
    private var states: [String: State] = [:]
    /// Report screens open now. With none, a failure goes to the notices.
    @ObservationIgnored var watchers = 0
    /// Where the notices keep it: no soldier has this id.
    private static let noticeId = -1

    init(session: SessionModel) { self.session = session }

    func forget() { states = [:] }

    // MARK: - Saving

    func state(unitId: Int, text: String) -> State {
        guard let account = session.accountId else { return .notSaved }
        let key = reportTextKey(unitId: unitId, text: text)
        if let known = states[stateKey(account, session.today, key)] { return known }
        switch log(account, session.today).entry(key) {
        case .saved: return .saved
        case .unsure: return .unsure
        case nil: return .notSaved
        }
    }

    /// Called whenever the text is shown, copied or shared; the task ends when
    /// it is settled. Nothing to do for a text already saved, being saved, or
    /// perhaps saved.
    @discardableResult
    func save(_ report: ReportPayload) -> Task<Void, Never>? {
        switch state(unitId: report.unitId, text: report.text) {
        case .saving, .saved, .unsure: return nil
        case .notSaved, .failed: return send(report)
        }
    }

    /// The leader asked for it, knowing it may be there already.
    @discardableResult
    func saveAgain(_ report: ReportPayload) -> Task<Void, Never>? {
        state(unitId: report.unitId, text: report.text) == .saving ? nil : send(report)
    }

    private func send(_ report: ReportPayload) -> Task<Void, Never>? {
        guard let account = session.accountId, !report.text.isEmpty else { return nil }
        let day = session.today
        let key = reportTextKey(unitId: report.unitId, text: report.text)
        let stateKey = stateKey(account, day, key)
        states[stateKey] = .saving
        // Until the answer is here nobody knows, and the app may not live to
        // hear it.
        remember(key, .unsure, account, day)
        return Task {
            do {
                let _: SavedReport = try await session.api.write("POST", "/api/reports", body: report).value
                remember(key, .saved, account, day)
                states[stateKey] = .saved
                session.notices.resolve(Self.noticeId)
            } catch {
                let lost = error is CancellationError || error as? APIError == .outcomeUnknown
                if !lost { remember(key, nil, account, day) }
                guard let message = lost ? "The connection dropped before the server answered." : await session.absorb(error) else { return }
                states[stateKey] = lost ? .unsure : .failed(message)
                Haptics.failed()
                if watchers == 0 {
                    session.notices.report(Self.noticeId, lost
                        ? "The connection dropped while saving the report. It may or may not be in report history."
                        : "The report was not saved to report history. \(message) Open the report again to retry.")
                }
            }
        }
    }

    // MARK: - What the phone remembers

    private func stateKey(_ account: Int, _ day: String, _ key: String) -> String { "\(account) \(day) \(key)" }
    private static func logKey(_ account: Int) -> String { "reportSaved.\(account)" }

    private func log(_ account: Int, _ day: String) -> ReportSavedLog {
        let stored = session.defaults.data(forKey: Self.logKey(account))
            .flatMap { try? JSONDecoder().decode(ReportSavedLog.self, from: $0) }
        return (stored ?? ReportSavedLog()).on(day)
    }

    private func remember(_ key: String, _ entry: ReportSavedLog.Entry?, _ account: Int, _ day: String) {
        var log = log(account, day)
        log.set(key, entry)
        session.defaults.set(try? JSONEncoder().encode(log), forKey: Self.logKey(account))
    }

    private static func optionsKey(_ account: Int) -> String { "reportOptions.\(account)" }

    /// Format, and Leave and Pass separate: this account's last choice.
    var options: ReportOptions {
        get {
            session.accountId.flatMap { session.defaults.data(forKey: Self.optionsKey($0)) }
                .flatMap { try? JSONDecoder().decode(ReportOptions.self, from: $0) } ?? ReportOptions()
        }
        set {
            guard let account = session.accountId else { return }
            session.defaults.set(try? JSONEncoder().encode(newValue), forKey: Self.optionsKey(account))
        }
    }

    // MARK: - Reading

    /// The unit's and everything below it, newest first, without their texts.
    func list(unitId: Int) async throws -> [SavedReport] {
        try await session.api.get("/api/reports", query: [URLQueryItem(name: "unit", value: String(unitId))])
    }

    func report(_ id: Int) async throws -> SavedReport {
        try await session.api.get("/api/reports/\(id)")
    }
}
