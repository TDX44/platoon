import Foundation
import PlatoonCore

// Booking, editing and cancelling absences. The form shows these errors
// itself, so they come back as values instead of going to the notices.

extension RosterStore {
    enum SaveOutcome: Equatable {
        case saved
        /// Saving would end this running absence. Nothing was sent: ask, then
        /// save again with it as `ending`.
        case wouldEnd(Absence)
        /// Not saved. The form stays open with everything that was typed.
        case failed(String)
        /// No answer came back, so nobody knows. The roster has been refreshed.
        case unknown(String)
        /// The session screen has taken over (signed out, locked, inactive).
        case sessionEnded
    }

    /// `GET /api/personnel/<id>/absences`, newest first.
    func absences(of personId: Int, retrying: Bool = true) async throws -> [Absence] {
        let r: AbsencesResponse = try await session.api.get("/api/personnel/\(personId)/absences", retrying: retrying)
        return r.absences
    }

    /// Books a new absence, or saves the edit of `draft.existing`. An edit is
    /// always a PUT on that row, never a second booking. `quietly` and `showing`
    /// are formation mode's: no confirmation, and the roster shows it at once.
    func save(_ draft: AbsenceDraft, for personId: Int, ending acknowledged: Absence? = nil,
              quietly: Bool = false, showing: Person? = nil) async -> SaveOutcome {
        session.tick()
        let day = today
        if let problem = draft.problem(today: day) { return .failed(problem) }
        guard beginSaving(personId, showing: showing) else { return .failed("Still saving the last change. Try again in a moment.") }
        // Not tied to the sheet: closing it must not cut a write short.
        return await Task { [self] in
            defer { endSaving(personId) }
            do {
                // The roster may not have seen the latest booking; ask.
                let running = try await absences(of: personId, retrying: false).first { $0.state == "active" }
                if let problem = draft.blocked(by: running, today: day) { return .failed(problem) }
                if let running = draft.wouldEnd(running, today: day), running != acknowledged {
                    return .wouldEnd(running)
                }
                let body = draft.payload(today: day)
                let name = person(personId).map(personLabel) ?? "Status"
                if let row = draft.existing {
                    let saved: Absence = try await session.api.write("PUT", "/api/schedules/\(row.id)", body: body).value
                    adopt(saved, replacing: row, for: personId)
                    if !quietly { session.notices.confirm("\(name): \(absenceTitle(saved)) saved.") }
                } else {
                    let (saved, status): (Absence, Int) = try await session.api.write(
                        "POST", "/api/personnel/\(personId)/schedule", body: body)
                    adopt(saved, replacing: nil, for: personId)
                    // 200 is the row that was already there: nothing was added.
                    if !quietly {
                        session.notices.confirm(status == 200
                            ? "\(name): \(absenceTitle(saved)) was already booked."
                            : "\(name): \(absenceTitle(saved)) saved.")
                    }
                }
                if !quietly { Haptics.marked() }
                // The server may have moved other absences too.
                Task { await refresh() }
                return .saved
            } catch {
                return await failure(error)
            }
        }.value
    }

    /// `DELETE /api/schedules/<id>`: this one absence, even one of a series.
    func cancel(_ absence: Absence, for personId: Int) async -> SaveOutcome {
        guard beginSaving(personId) else { return .failed("Still saving the last change. Try again in a moment.") }
        return await Task { [self] in
            defer { endSaving(personId) }
            do {
                let _: Deleted = try await session.api.write(
                    "DELETE", "/api/schedules/\(absence.id)", body: Optional<AbsencePayload>.none).value
                apply(personId) { p in
                    p.scheduledEvents.removeAll { $0.id == absence.id }
                    if absence.state == "active" { p.returnToDuty() }
                }
                let name = person(personId).map(personLabel) ?? "Absence"
                session.notices.confirm("\(name): \(absenceTitle(absence)) cancelled.")
                Task { await refresh() }
                return .saved
            } catch {
                return await failure(error)
            }
        }.value
    }

    private struct Deleted: Decodable {}

    private func failure(_ error: Error) async -> SaveOutcome {
        Haptics.failed()
        if error is CancellationError || error as? APIError == .outcomeUnknown {
            let fresh = await refresh()
            return .unknown("The connection dropped before the server answered, so this may or may not have gone through. "
                + (fresh ? "The roster has been refreshed: check it before you try again."
                         : "The roster can't be refreshed right now either: check it before you try again."))
        }
        guard let message = await session.absorb(error) else { return .sessionEnded }
        // 404, 409 and the rest mean this phone's copy is behind.
        if case .server = error as? APIError { Task { await refresh() } }
        return .failed(message)
    }

    /// Puts a saved absence on the roster row the way the server does: the
    /// current one is the soldier's status, one still to come is listed.
    private func adopt(_ saved: Absence, replacing old: Absence?, for personId: Int) {
        apply(personId) { p in
            p.scheduledEvents.removeAll { $0.id == saved.id }
            if saved.state == "active" {
                p.scheduledEvents.removeAll { $0.state == "active" }
                p.status = saved.status; p.fromDate = saved.fromDate
                p.toDate = saved.toDate; p.notes = saved.notes
            } else if old?.state == "active" {
                p.returnToDuty()
            }
            if saved.state != "completed" { p.scheduledEvents.append(saved) }
        }
    }
}

private extension Person {
    /// `_sync_person_status()` with nothing current: present, and unaccounted
    /// unless marked today.
    mutating func returnToDuty() {
        status = "present"; fromDate = ""; toDate = ""; notes = ""
    }
}
