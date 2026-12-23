import Foundation
import Observation
import PlatoonCore

/// The duty roster of one unit, a day at a time.
@Observable
@MainActor
final class DutyModel {
    enum Outcome: Equatable {
        case saved
        /// Certainly not saved.
        case failed(String)
        /// Nobody knows.
        case unknown(String)
        case sessionEnded
    }

    let store: RosterStore
    var session: SessionModel { store.session }
    var unitId: Int { store.unitId }
    private(set) var day: String
    let entries = Live<[DutyEntry]>()
    /// Who is away on `day`, by person id. A help, not a gate: without it a duty
    /// can still be entered.
    let away = Live<[Int: DutyConflict]>()
    private(set) var saving = false
    private var followsToday = true

    init(store: RosterStore) {
        self.store = store
        day = store.session.today
    }

    @discardableResult
    func go(to new: String) -> Task<Void, Never>? {
        guard isRealDate(new) else { return nil }
        followsToday = new == session.today
        guard new != day else { return nil }
        show(new)
        return Task { await reload() }
    }

    private func show(_ new: String) {
        day = new
        entries.clear()
        away.clear()
    }

    func reload() async {
        if followsToday, day != session.today { show(session.today) }
        let day = day
        async let list: Bool = entries.load(session) { [self] in try await fetch(day) }
        async let out: Void = loadAway()
        _ = await (list, out)
    }

    func loadAway() async {
        let day = day
        await away.load(session) { [self] in
            let map: [String: DutyConflict] = try await session.api.get("/api/duty/conflicts", query: query(day))
            return Dictionary(map.compactMap { k, v in Int(k).map { ($0, v) } }) { $1 }
        }
    }

    private func query(_ day: String) -> [URLQueryItem] {
        [URLQueryItem(name: "unit", value: String(unitId)), URLQueryItem(name: "date", value: day)]
    }

    private func fetch(_ day: String, retrying: Bool = true) async throws -> [DutyEntry] {
        try await session.api.get("/api/duty", query: query(day), retrying: retrying)
    }

    /// The soldiers who have this duty on the day already.
    func onDuty(_ type: String) -> Set<Int> {
        Set((entries.value ?? []).filter { $0.dutyType == type }.compactMap(\.personId))
    }

    // MARK: - Changing it

    /// Through the bulk route: a repeat of it never books the duty twice.
    func add(_ type: String, _ person: Person, notes: String, on day: String) async -> Outcome {
        guard !saving else { return .failed("Still saving the last change.") }
        saving = true
        // Not tied to the sheet: closing it must not cut a write short.
        return await Task { [self] in
            defer { saving = false }
            let who = personLabel(person)
            let body = DutyBulk(unitId: unitId, entries: [.init(date: day, dutyType: type, personId: person.id, notes: notes)])
            do {
                let reply: DutyBulkReply = try await session.api.write("POST", "/api/duty/bulk", body: body).value
                if reply.created == 0 {
                    store.notices.confirm("\(who) already had \(type) on \(formatDateShort(day)). Nothing was changed.")
                } else {
                    if day == self.day {
                        entries.change { list in list += reply.entries.filter { new in !list.contains { $0.id == new.id } } }
                    }
                    store.notices.confirm("\(who): \(type) on \(formatDateShort(day)) saved.")
                    Haptics.marked()
                }
                Task { await reload() }
                return .saved
            } catch {
                return await failure(error, on: day, isDone: { $0.contains { $0.dutyType == type && $0.personId == person.id } },
                                    done: "\(who): \(type) on \(formatDateShort(day)) is on the roster.",
                                    notDone: "The connection dropped and the duty is not on the roster. Try again.")
            }
        }.value
    }

    func remove(_ entry: DutyEntry) async -> Outcome {
        guard !saving else { return .failed("Still saving the last change.") }
        saving = true
        return await Task { [self] in
            defer { saving = false }
            let what = "\(entry.dutyType) on \(formatDateShort(entry.date)), \(entry.name)"
            do {
                let _: Removed = try await session.api.write("DELETE", "/api/duty/\(entry.id)", body: Optional<DutyBulk>.none).value
                entries.change { $0.removeAll { $0.id == entry.id } }
                store.notices.confirm("\(what): removed.")
                Task { await reload() }
                return .saved
            } catch APIError.server(status: 404, _, _) {
                entries.change { $0.removeAll { $0.id == entry.id } }
                store.notices.confirm("\(what): somebody had removed it already.")
                Task { await reload() }
                return .saved
            } catch {
                return await failure(error, on: entry.date, isDone: { !$0.contains { $0.id == entry.id } },
                                    done: "\(what): removed.",
                                    notDone: "The connection dropped and \(entry.name) is still on the roster. Try again.")
            }
        }.value
    }

    private struct Removed: Decodable {}

    /// Without an answer, the day's own list is the only one who knows.
    private func failure(_ error: Error, on day: String, isDone: ([DutyEntry]) -> Bool, done: String, notDone: String) async -> Outcome {
        Haptics.failed()
        if error is CancellationError || error as? APIError == .outcomeUnknown {
            do {
                let now = try await fetch(day)
                if day == self.day { entries.set(now) }
                guard isDone(now) else { return .failed(notDone) }
                store.notices.confirm(done)
                return .saved
            } catch {
                guard await session.absorb(error) != nil else { return .sessionEnded }
                return .unknown("The connection dropped before the server answered, and the duty roster can't be loaded to check. Look at \(formatDateShort(day)) again before you rely on it.")
            }
        }
        guard let message = await session.absorb(error) else { return .sessionEnded }
        if case .server = error as? APIError { Task { await reload() } }
        return .failed(message)
    }
}
