import Foundation
import Observation
import PlatoonCore

/// One unit's roster (its whole subtree) and every change made to it.
///
/// `rows` is the server's last word. A mark being saved lies over its row as an
/// overlay, so the tap shows at once, and a failure only has to lift the
/// overlay: whatever a refresh brought in the meantime is what appears.
@Observable
@MainActor
final class RosterStore {
    let unitId: Int
    let session: SessionModel

    private(set) var rows: [Person] = []
    private var overlays: [Int: Person] = [:]
    /// Soldiers with a write in flight. One at a time each: a second tap does
    /// nothing, and one soldier's save never waits for another's.
    private(set) var saving: Set<Int> = []

    /// When the server last answered with the roster; nil before the first.
    private(set) var loadedAt: Date?
    /// Why the last refresh failed; nil once one works.
    private(set) var loadError: String?
    private var refreshesInFlight = 0
    var isRefreshing: Bool { refreshesInFlight > 0 }
    /// Moves on each applied refresh and each saved change, for a screen that
    /// loads something beside the roster.
    private(set) var generation = 0

    /// This unit's TDY lists, in the unit's own order; nil until they load.
    private(set) var settings: UnitSettings?
    private(set) var settingsError: String?

    // Requests and answers in the order they happened on this phone. A roster
    // asked for before a save finished is older than that save, whenever it
    // lands, so it may not overwrite the soldier the save was about.
    @ObservationIgnored private var sequence = 0
    @ObservationIgnored private var appliedRefresh = 0
    @ObservationIgnored private var changedAt: [Int: Int] = [:]
    /// The session's saves this roster knows about. A soldier is on the roster
    /// of every unit above them, and each of those is its own copy.
    @ObservationIgnored private var savesSeen = 0

    init(unitId: Int, session: SessionModel) {
        self.unitId = unitId
        self.session = session
    }

    var people: [Person] { rows.map { overlays[$0.id] ?? $0 } }
    func person(_ id: Int) -> Person? { overlays[id] ?? rows.first { $0.id == id } }
    var today: String { session.today }

    // MARK: - Loading

    /// Whether opening this roster has to load it: never loaded, not in the last
    /// 20 seconds (coming back from a soldier's page is no reason to load it all
    /// again), or somebody was saved from another unit's roster since.
    var needsRefresh: Bool {
        guard let loadedAt, savesSeen == session.savesSettled else { return true }
        return Date().timeIntervalSince(loadedAt) > 20
    }

    /// Loads the roster. False when it failed; what was on screen stays.
    /// It runs in its own task: pull-to-refresh cancels its caller as soon as
    /// the list redraws, and a half-done refresh must still finish.
    @discardableResult
    func refresh() async -> Bool {
        await Task { await performRefresh() }.value
    }

    private func performRefresh() async -> Bool {
        sequence += 1
        let started = sequence
        let saves = session.savesSettled
        refreshesInFlight += 1
        defer { refreshesInFlight -= 1 }
        session.tick()
        Task { await loadSettings() }
        do {
            let fresh: [Person] = try await session.api.get(
                "/api/personnel", query: [URLQueryItem(name: "unit", value: String(unitId))])
            // A slower, older answer says nothing a newer one didn't.
            guard started > appliedRefresh else { return true }
            appliedRefresh = started
            savesSeen = saves
            rows = fresh.map { row in
                guard (changedAt[row.id] ?? 0) > started, let ours = rows.first(where: { $0.id == row.id }) else { return row }
                return ours
            }
            loadedAt = Date()
            loadError = nil
            generation += 1
            return true
        } catch {
            if let message = await session.absorb(error), started > appliedRefresh { loadError = message }
            return false
        }
    }

    /// `GET /api/settings?unit=<id>`: the TDY lists, and the organization's
    /// clock. The roster does not wait for it.
    func loadSettings() async {
        do {
            let s: UnitSettings = try await session.api.get(
                "/api/settings", query: [URLQueryItem(name: "unit", value: String(unitId))])
            settings = s
            settingsError = nil
            session.adopt(timezone: s.timezone)
        } catch {
            if let message = await session.absorb(error) { settingsError = message }
        }
    }

    // MARK: - Marking present

    /// What a tap on "Mark present" led to.
    enum MarkStart {
        /// Sent; the task ends when it is settled.
        case started(Task<MarkResult, Never>)
        /// It would end this absence for good. Nothing was sent: ask, then call
        /// `endAbsence(_:)`.
        case needsConfirmation(EndAbsencePrompt)
        /// Already marked, already saving, or no longer on the roster.
        case nothingToDo
    }

    /// How it ended. The notices have been told already.
    enum MarkResult: Equatable {
        /// The server has it.
        case saved
        /// The server left the soldier as they are: somebody booked them away.
        case refused(String)
        case failed(String)
        /// No answer came back, and the roster can't say or says otherwise.
        case unknown(String)
        /// The session screen has taken over.
        case sessionEnded
    }

    /// The question before an absence is ended, holding what the leader saw.
    struct EndAbsencePrompt: Identifiable {
        let person: Person
        var id: Int { person.id }
    }

    /// `quietly` leaves out the confirmation and its haptic, for formation mode,
    /// whose next card says it. Failures are never quiet.
    @discardableResult
    func markPresent(_ id: Int, quietly: Bool = false) -> MarkStart {
        session.tick()
        guard let p = person(id), !saving.contains(id) else { return .nothingToDo }
        switch markPresentPlan(p, today: today) {
        case .alreadyPresent: return .nothingToDo
        case .guarded: return .started(sendMark(p, guarded: true, quietly: quietly))
        case .arrived: return .started(sendMark(p, guarded: false, quietly: quietly))
        case .endsAbsence: return .needsConfirmation(EndAbsencePrompt(person: p))
        }
    }

    /// The leader has read the question and said yes.
    @discardableResult
    func endAbsence(_ prompt: EndAbsencePrompt, quietly: Bool = false) -> Task<MarkResult, Never>? {
        guard !saving.contains(prompt.id), person(prompt.id) != nil else { return nil }
        return sendMark(prompt.person, guarded: false, quietly: quietly)
    }

    /// Takes today's mark back: Undo, and "Unmark present" in the row's menu.
    @discardableResult
    func unmarkPresent(_ id: Int) -> Task<MarkResult, Never>? {
        guard let p = person(id), !saving.contains(id), isPresentToday(p, today: today) else { return nil }
        var shown = p
        shown.presentDate = ""
        let undone: (Person) -> Bool = { [self] in !isPresentToday($0, today: today) }
        return save(p, showing: shown, failed: "\(personLabel(p)) is still marked present.", quietly: false, isDone: undone) { [self] in
            let reply: PersonReply = try await session.api.write(
                "PUT", "/api/personnel/\(id)", body: UnmarkBody()).value
            adopt(reply.person)
            session.notices.confirm("\(personLabel(p)) is no longer marked present.")
            return .saved
        }
    }

    private struct UnmarkBody: Encodable {
        let present_date = ""
    }

    private struct MarkBody: Encodable {
        let status = "present"
        let present_date: String
        /// Only for an unaccounted soldier: the server then leaves anybody
        /// alone who is away or marked by the time it arrives.
        var only_if_unaccounted: Bool?
        /// Only when an absence ends: its reason goes with it.
        var notes: String?
        /// Only when an absence ends: the one the leader was looking at. The
        /// server answers 409 and ends nothing when another is running.
        var seen_status: String?
        var seen_from_date: String?
        var seen_to_date: String?
    }

    /// `p` is the soldier as the leader saw them when they tapped.
    private func sendMark(_ p: Person, guarded: Bool, quietly: Bool) -> Task<MarkResult, Never> {
        let day = today
        var shown = p
        shown.status = "present"; shown.presentDate = day
        shown.fromDate = ""; shown.toDate = ""; shown.notes = guarded ? p.notes : ""
        if !quietly { Haptics.marked() }
        let done: (Person) -> Bool = { isPresentToday($0, today: day) }
        return save(p, showing: shown, failed: "\(personLabel(p)) was not marked present.", quietly: quietly, isDone: done) { [self] in
            if !guarded { try await checkStillRunning(p) }
            let body = guarded ? MarkBody(present_date: day, only_if_unaccounted: true)
                               : MarkBody(present_date: day, notes: "", seen_status: p.status,
                                          seen_from_date: p.fromDate, seen_to_date: p.toDate)
            let reply: PersonReply = try await session.api.write("PUT", "/api/personnel/\(p.id)", body: body).value
            adopt(reply.person)
            return settleMark(p, reply, day: day, undoable: guarded, quietly: quietly)
        }
    }

    /// Says what the server did with a mark, which is not always what was asked.
    private func settleMark(_ p: Person, _ reply: PersonReply, day: String, undoable: Bool, quietly: Bool) -> MarkResult {
        let who = personLabel(p)
        let row = reply.person
        if reply.skipReason == "already_accounted" {
            if !quietly { session.notices.confirm("\(who) was already marked present.") }
        } else if reply.skipped || row.status != "present" {
            // Somebody booked an absence this roster had not seen yet.
            let range = absenceRange(from: row.fromDate, to: row.toDate)
            let message = "\(who) was not marked present: now on the roster as \(statusLabel(row.status))"
                + (range.isEmpty ? "." : ", \(range).")
            session.notices.report(p.id, message)
            return .refused(message)
        } else if row.presentDate != day {
            let message = "\(who) was not marked present for today. Try again."
            session.notices.report(p.id, message)
            return .failed(message)
        } else if !quietly {
            let undo: @MainActor () -> Void = { [weak self] in _ = self?.unmarkPresent(p.id) }
            session.notices.confirm("\(who) marked present.", undo: undoable ? undo : nil)
        }
        return .saved
    }

    /// A roster from before somebody booked two weeks of leave over a "late"
    /// must not end the leave. The mark says which absence it means
    /// (`seen_status`) and the server refuses any other; looking first catches
    /// nearly all of them with a message that names the new absence.
    private func checkStillRunning(_ p: Person) async throws {
        let history: AbsencesResponse = try await session.api.get("/api/personnel/\(p.id)/absences", retrying: false)
        // None running is fine: there is nothing left to lose.
        guard let running = history.absences.first(where: { $0.state == "active" }) else { return }
        if running.status != p.status || running.fromDate != p.fromDate || running.toDate != p.toDate {
            throw ChangedMeanwhile(now: running)
        }
    }

    struct ChangedMeanwhile: Error {
        let now: Absence
    }

    // MARK: - One write

    /// Runs one write on one soldier: shows `showing` until it is settled, lets
    /// nothing else write to them meanwhile, and on any failure puts the row
    /// back and says so. The task is not tied to a screen. `isDone` tells from a
    /// refreshed row whether a write that got no answer went through.
    private func save(_ p: Person, showing: Person, failed: String, quietly: Bool, isDone: @escaping (Person) -> Bool,
                      _ write: @escaping @MainActor () async throws -> MarkResult) -> Task<MarkResult, Never> {
        saving.insert(p.id)
        overlays[p.id] = showing
        return Task {
            do {
                let result = try await write()
                release(p.id)
                return result
            } catch {
                release(p.id)
                return await explain(error, personId: p.id, failed: failed, quietly: quietly, isDone: isDone)
            }
        }
    }

    private func release(_ id: Int) {
        overlays[id] = nil
        saving.remove(id)
    }

    /// Tells the leader what a failed write means and, unless the phone is
    /// plainly offline, gets the roster the server really has.
    private func explain(_ error: Error, personId: Int, failed: String, quietly: Bool,
                         isDone: (Person) -> Bool) async -> MarkResult {
        if let changed = error as? ChangedMeanwhile {
            let message = "\(failed) The absence changed: now \(absenceTitle(changed.now)). The roster has been refreshed."
            session.notices.report(personId, message)
            await refresh()
            return .refused(message)
        }
        let unknown = error is CancellationError || error as? APIError == .outcomeUnknown
        if unknown {
            let who = person(personId).map(personLabel) ?? "this soldier"
            session.notices.report(personId, "The connection dropped while saving \(who). Checking the roster…")
            guard await refresh() else {
                let message = "The connection dropped while saving \(who), and the roster can't be refreshed. Pull down to refresh before you rely on it."
                session.notices.reword(personId, message)
                return .unknown(message)
            }
            let row = person(personId)
            let done = row.map(isDone) ?? false
            if done && quietly {
                session.notices.resolve(personId)
                return .saved
            }
            let now = row.map { isUnaccounted($0, today: today) ? "still unaccounted" : statusLabel($0.status).lowercased() }
            let message = "The connection dropped while saving \(who). On the server they are \(now ?? "no longer on this roster")."
            session.notices.reword(personId, message)
            return done ? .saved : .unknown(message)
        }
        guard let reason = await session.absorb(error) else { return .sessionEnded }
        session.notices.report(personId, "\(failed) \(reason)")
        if error as? APIError != .unavailable { await refresh() }
        return .failed("\(failed) \(reason)")
    }

    // MARK: - Adopting what the server answered

    /// Takes the row a PUT answered with. It carries no `scheduled_events`, so
    /// the ones already known stay.
    private func adopt(_ row: Person) {
        guard let i = rows.firstIndex(where: { $0.id == row.id }) else { return }
        var new = row
        new.scheduledEvents = rows[i].scheduledEvents.filter { $0.state != "active" || row.status != "present" }
        rows[i] = new
        overlays[row.id] = nil
        touched(row.id)
    }

    private func touched(_ id: Int) {
        sequence += 1
        changedAt[id] = sequence
        generation += 1
        session.notices.resolve(id)
        let wasCurrent = savesSeen == session.savesSettled
        session.countsChanged()
        if wasCurrent { savesSeen = session.savesSettled }
    }

    // MARK: - Hooks for RosterStore+Absences

    /// `showing` lies over the row until the save is settled, as for a mark.
    func beginSaving(_ id: Int, showing: Person? = nil) -> Bool {
        guard saving.insert(id).inserted else { return false }
        overlays[id] = showing
        return true
    }
    func endSaving(_ id: Int) { release(id) }

    /// Rewrites one row from an absence the server has just saved, so the
    /// roster is right even if the refresh that follows can't get through.
    func apply(_ personId: Int, _ change: (inout Person) -> Void) {
        guard let i = rows.firstIndex(where: { $0.id == personId }) else { return }
        change(&rows[i])
        touched(personId)
    }
}
