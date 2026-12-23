import Foundation
import PlatoonCore

// A soldier's rank, name and "doesn't attend formation": the parts of the
// profile form that live on the roster row.

extension RosterStore {
    enum IdentityOutcome: Equatable {
        case saved(Person)
        /// Not saved, and the field it is about, if the server named one.
        case failed(String, field: String?)
        /// No answer, and the roster can't say.
        case unknown(String)
        case sessionEnded
    }

    /// `PUT /api/personnel/<id>` with the changed keys only.
    func saveIdentity(_ changes: IdentityDraft.Changes, for personId: Int) async -> IdentityOutcome {
        guard beginSaving(personId) else { return .failed("Still saving the last change. Try again in a moment.", field: nil) }
        return await Task { [self] in
            defer { endSaving(personId) }
            do {
                let reply: PersonReply = try await session.api.write("PUT", "/api/personnel/\(personId)", body: changes).value
                apply(personId) { p in
                    p.rank = reply.person.rank; p.last = reply.person.last; p.first = reply.person.first
                    p.noFormation = reply.person.noFormation
                }
                return .saved(reply.person)
            } catch {
                if error is CancellationError || error as? APIError == .outcomeUnknown {
                    guard await refresh() else {
                        return .unknown("The connection dropped while saving, and the roster can't be refreshed. Check it before you try again.")
                    }
                    guard let row = person(personId) else { return .failed("They are no longer on this roster.", field: nil) }
                    if changes.isOn(row) {
                        session.countsChanged()
                        return .saved(row)
                    }
                    return .failed("The connection dropped and the change is not on the server.", field: nil)
                }
                guard let message = await session.absorb(error) else { return .sessionEnded }
                if case .server(let status, _, let field) = error as? APIError {
                    if status == 404 { Task { await refresh() } }
                    return .failed(message, field: field)
                }
                return .failed(message, field: nil)
            }
        }.value
    }
}
