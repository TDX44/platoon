import Foundation
import Observation
import PlatoonCore

/// One full accountability check: who is on it, marking them, closing it.
/// Marks never touch the daily roster; the server keeps the two apart.
@Observable
@MainActor
final class CheckModel {
    enum Outcome: Equatable {
        case saved
        /// Certainly not saved.
        case failed(String)
        case sessionEnded
    }

    let session: SessionModel
    let checkId: Int
    let detail = Live<CheckDetail>()
    /// Soldiers whose mark is on its way.
    private(set) var saving: Set<Int> = []
    /// Closing, deleting or the formation mark.
    private(set) var busy = false

    init(session: SessionModel, checkId: Int) {
        self.session = session
        self.checkId = checkId
    }

    var check: CheckSummary? { detail.value?.check }
    var entries: [CheckEntry] { detail.value?.entries ?? [] }
    var isOpen: Bool { check?.open ?? false }
    private var path: String { "/api/checks/\(checkId)" }

    @discardableResult
    func reload() async -> Bool {
        await detail.load(session) { [session, path] in try await session.api.get(path) }
    }

    private func fetch() async throws -> CheckDetail {
        try await session.api.get(path, retrying: false)
    }

    func entry(_ personId: Int) -> CheckEntry? { entries.first { $0.personId == personId } }

    // MARK: - Marking

    /// One soldier, with Undo back to what they had.
    @discardableResult
    func mark(_ personId: Int, _ result: String, method: String = "", note: String? = nil) async -> Outcome {
        guard let before = entry(personId) else { return .failed("That soldier is no longer on this check.") }
        let mark = CheckMark(personId: personId, result: result, method: method, note: note ?? before.note)
        let outcome = await send([mark])
        if outcome == .saved {
            let undo = CheckMark(personId: personId, result: before.result, method: before.method, note: before.note)
            session.notices.confirm("\(personLabel(before)): \(checkResultLabel(result).lowercased()).") { [weak self] in
                Task { await self?.send([undo]) }
            }
        }
        return outcome
    }

    /// Everybody marked present at today's formation who is not checked yet.
    func markFormation() async -> Outcome {
        let marks = checkFormationMarks(entries)
        guard !marks.isEmpty, !busy else { return .saved }
        busy = true
        defer { busy = false }
        let outcome = await send(marks)
        if outcome == .saved { session.notices.confirm("\(marks.count) accounted for at today's formation.") }
        return outcome
    }

    /// Each batch is sent once. Without an answer the check itself says what
    /// was saved.
    private func send(_ marks: [CheckMark]) async -> Outcome {
        let ids = Set(marks.map(\.personId))
        guard saving.isDisjoint(with: ids) else { return .failed("Still saving the last mark.") }
        saving.formUnion(ids)
        return await Task { [self] in
            defer { saving.subtract(ids) }
            for batch in checkMarkBatches(marks) {
                do {
                    let reply: CheckMarksReply = try await session.api.write("POST", "\(path)/marks", body: CheckMarks(marks: batch)).value
                    apply(reply)
                } catch APIError.server(status: 409, _, _) {
                    // `check_closed`: somebody closed it meanwhile.
                    Haptics.failed()
                    await reload()
                    return .failed("This check has been closed. Nothing more can be marked on it.")
                } catch {
                    Haptics.failed()
                    if error is CancellationError || error as? APIError == .outcomeUnknown {
                        guard let now = try? await fetch() else {
                            return .failed("The connection dropped before the server answered, and the check can't be loaded to see what was saved. Pull to refresh.")
                        }
                        detail.set(now)
                        let missed = marks.filter { m in now.entries.first { $0.personId == m.personId }?.result != m.result }
                        if missed.isEmpty { continue }
                        return .failed(missed.count == 1 ? "The connection dropped and the mark was not saved. Try again."
                                                         : "The connection dropped and \(missed.count) marks were not saved. Try again.")
                    }
                    guard let message = await session.absorb(error) else { return .sessionEnded }
                    if case .server = error as? APIError { Task { await reload() } }
                    return .failed(message)
                }
            }
            Haptics.answered()
            return .saved
        }.value
    }

    private func apply(_ reply: CheckMarksReply) {
        detail.change { d in
            d.check = reply.check
            for e in reply.entries {
                if let i = d.entries.firstIndex(where: { $0.personId == e.personId }) { d.entries[i] = e }
            }
        }
    }

    // MARK: - Closing and deleting

    /// Closed, with the server's report in `detail`.
    func close() async -> Outcome {
        guard !busy else { return .failed("Still working on the last change.") }
        busy = true
        return await Task { [self] in
            defer { busy = false }
            do {
                let reply: CheckCloseReply = try await session.api.write("POST", "\(path)/close", body: Optional<CheckMarks>.none).value
                detail.change { $0.check = reply.check; $0.report = reply.report }
                Haptics.marked()
                return .saved
            } catch APIError.server(status: 409, _, _) {
                // `check_closed`: somebody else closed it. That is what was wanted.
                await reload()
                session.notices.confirm("Somebody had closed this check already.")
                return .saved
            } catch {
                if error is CancellationError || error as? APIError == .outcomeUnknown {
                    if let now = try? await fetch() {
                        detail.set(now)
                        return now.check.open ? .failed("The connection dropped and the check is still open. Try again.") : .saved
                    }
                    return .failed("The connection dropped before the server answered. Pull to refresh to see whether it was closed.")
                }
                guard let message = await session.absorb(error) else { return .sessionEnded }
                return .failed(message)
            }
        }.value
    }

    func delete() async -> Outcome {
        guard !busy else { return .failed("Still working on the last change.") }
        busy = true
        return await Task { [self] in
            defer { busy = false }
            do {
                let _: Deleted = try await session.api.write("DELETE", path, body: Optional<CheckMarks>.none).value
                session.notices.confirm("Check deleted.")
                return .saved
            } catch APIError.server(status: 404, _, _) {
                session.notices.confirm("Somebody had deleted this check already.")
                return .saved
            } catch {
                if error is CancellationError || error as? APIError == .outcomeUnknown {
                    do {
                        _ = try await fetch()
                        return .failed("The connection dropped and the check is still there. Try again.")
                    } catch APIError.server(status: 404, _, _) {
                        session.notices.confirm("Check deleted.")
                        return .saved
                    } catch {
                        return .failed("The connection dropped before the server answered. Look at the list again before you rely on it.")
                    }
                }
                guard let message = await session.absorb(error) else { return .sessionEnded }
                return .failed(message)
            }
        }.value
    }

    private struct Deleted: Decodable {}
}
