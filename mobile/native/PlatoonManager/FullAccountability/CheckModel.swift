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
        /// Not saved: another leader marked them first. The list has their mark now.
        case changed(String)
        /// No answer came back and the check can't be asked: nobody knows.
        case unknown(String)
        case sessionEnded
    }

    let session: SessionModel
    let checkId: Int
    /// How many marks go in one request; smaller in the tests.
    private let batchSize: Int
    let detail = Live<CheckDetail>()
    /// Soldiers whose mark is on its way.
    private(set) var saving: Set<Int> = []
    /// Closing, deleting or the formation mark.
    private(set) var busy = false

    init(session: SessionModel, checkId: Int, batchSize: Int = CHECK_MARKS_MAX) {
        self.session = session
        self.batchSize = batchSize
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

    /// Whether the server still has it. Nil when it can't be asked.
    func isThere() async -> Bool? {
        do {
            _ = try await detail.ask(fetch)
            return true
        } catch APIError.server(status: 404, _, _) {
            return false
        } catch {
            return nil
        }
    }

    private func fetch() async throws -> CheckDetail {
        try await session.api.get(path, retrying: false)
    }

    /// The other open checks its soldiers are on. The server puts new marks there too.
    var alsoOpen: [CheckLink] { detail.value?.alsoOpen ?? [] }

    func entry(_ personId: Int) -> CheckEntry? { entries.first { $0.personId == personId } }

    // MARK: - Marking

    /// One soldier, with Undo back to what they had. `seen` is the entry as it
    /// was drawn when they were tapped. The list is long and the leader moves
    /// on, so a mark that failed is said at the bottom of whichever screen is
    /// open and stays there; the sheet, which says it itself, is not `telling`.
    @discardableResult
    func mark(_ personId: Int, _ result: String, method: String = "", note: String? = nil, seen: CheckEntry? = nil,
              telling: Bool = true) async -> Outcome {
        guard let before = seen ?? entry(personId) else { return .failed("That soldier is no longer on this check.") }
        let who = personLabel(before)
        let notices = session.notices   // a sign-out meanwhile starts new ones
        let mark = CheckMark(personId: personId, result: result, method: method, note: note ?? before.note, seen: before.result)
        let outcome = await send([mark])
        if outcome == .saved {
            let undo = CheckMark(personId: personId, result: before.result, method: before.method, note: before.note, seen: result)
            let said = checkResultLabel(result).lowercased()
            notices.resolve(personId)
            notices.confirm("\(who): \(said).") { [self] in
                Task {
                    switch await send([undo]) {
                    case .saved, .sessionEnded: break
                    case .failed(let why): notices.report(personId, "\(who) is still marked \(said) on the check. \(why)")
                    case .changed(let why): notices.report(personId, "Not undone: \(why)")
                    case .unknown(let why): notices.report(personId, "\(who): \(why)")
                    }
                }
            }
        } else if telling {
            switch outcome {
            case .saved, .sessionEnded: break
            case .failed(let why): notices.report(personId, "\(who) was not marked on the check. \(why)")
            case .changed(let why): notices.report(personId, "Not saved: \(why)")
            case .unknown(let why): notices.report(personId, "\(who): \(why)")
            }
        }
        return outcome
    }

    /// The people marked present today whom the leader was asked about, less
    /// those another leader has marked while the question was up.
    func markFormation(_ asked: [Int]) async -> Outcome {
        guard !busy else { return .failed("Still working on the last change.") }
        let marks = checkFormationMarks(entries, asked: asked)
        guard !marks.isEmpty else {
            session.notices.confirm(checkFormationDone(marked: 0, asked: asked.count))
            return .saved
        }
        busy = true
        defer { busy = false }
        let outcome = await send(marks)
        if outcome == .saved { session.notices.confirm(checkFormationDone(marked: marks.count, asked: asked.count)) }
        return outcome
    }

    /// Several at once, from a list. `saved` is them as these marks left them, by
    /// what the server answered; with a later batch refused it is not everybody.
    func markAll(_ marks: [CheckMark]) async -> (outcome: Outcome, saved: [CheckEntry]) {
        var saved: [CheckEntry] = []
        let outcome = await send(marks) { saved += $0 }
        return (outcome, saved)
    }

    enum UndoOutcome: Equatable {
        /// Put back, except those another leader has changed since.
        case undone(kept: Int)
        case notUndone(String)
        case sessionEnded
    }

    /// Puts back what `before` says, for those still exactly as `saved` has them:
    /// another leader's later mark stands.
    func putBack(_ before: [CheckMark], saved: [CheckEntry]) async -> UndoOutcome {
        let mine = checkStillMine(saved, entries)
        let back = before.filter { mine.contains($0.personId) }
        guard !back.isEmpty else { return .notUndone("another leader has changed it since.") }
        switch await send(back) {
        case .saved: return .undone(kept: before.count - back.count)
        case .failed(let why), .changed(let why), .unknown(let why): return .notUndone(why)
        case .sessionEnded: return .sessionEnded
        }
    }

    /// Each batch is sent once. Without an answer the check itself says what
    /// was saved. `saved` hears of each batch that was, whatever becomes of the rest.
    private func send(_ marks: [CheckMark], saved: @escaping @MainActor ([CheckEntry]) -> Void = { _ in }) async -> Outcome {
        let ids = Set(marks.map(\.personId))
        guard saving.isDisjoint(with: ids) else { return .failed("Still saving the last mark.") }
        saving.formUnion(ids)
        return await Task { [self] in
            defer { saving.subtract(ids) }
            var settled = 0   // in the batches before this one, all saved
            for batch in checkMarkBatches(marks, size: batchSize) {
                defer { settled += batch.count }
                do {
                    let reply: CheckMarksReply = try await session.api.write("POST", "\(path)/marks", body: CheckMarks(marks: batch)).value
                    apply(reply.entries, reply.report)
                    detail.change { $0.check = reply.check }
                    saved(reply.entries)
                } catch APIError.markChanged(let now) {
                    // Whose answer is right is for the two of them: never sent again
                    // by itself.
                    Haptics.failed()
                    apply(now.entries, now.report)
                    Task { await reload() }   // the numbers, which this answer leaves out
                    return .changed("\(checkChangedText(now.entries)). The list is up to date now; mark again if you still want to.")
                } catch APIError.server(status: 409, _, _) {
                    // `check_closed`: somebody closed it meanwhile.
                    Haptics.failed()
                    await reload()
                    return .failed("This check has been closed. Nothing more can be marked on it.")
                } catch {
                    Haptics.failed()
                    if error is CancellationError || error as? APIError == .outcomeUnknown {
                        guard let now = try? await detail.ask(fetch) else {
                            return .unknown("The connection dropped before the server answered, and the check can't be loaded to see what was saved. Pull down to refresh before you rely on it.")
                        }
                        let there = now.entries.filter { e in batch.contains { checkEntryHolds(e, $0) } }
                        saved(there)
                        let held = there.count
                        if held == batch.count { continue }
                        // The batches after this one were never sent.
                        let left = marks.count - settled - held
                        return .failed(marks.count == 1 ? "The connection dropped and the mark was not saved. Try again."
                                                        : "The connection dropped and \(left) of \(marks.count) marks \(left == 1 ? "was" : "were") not saved. Try again.")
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

    private func apply(_ entries: [CheckEntry], _ report: String?) {
        detail.change { d in
            for e in entries {
                if let i = d.entries.firstIndex(where: { $0.personId == e.personId }) { d.entries[i] = e }
            }
            if let report { d.report = report }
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
                    if let now = try? await detail.ask(fetch) {
                        return now.check.open ? .failed("The connection dropped and the check is still open. Try again.") : .saved
                    }
                    return .unknown("The connection dropped before the server answered. Pull down to refresh to see whether the check was closed.")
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
                        return .unknown("The connection dropped before the server answered. Look at the list again to see whether the check was deleted.")
                    }
                }
                guard let message = await session.absorb(error) else { return .sessionEnded }
                return .failed(message)
            }
        }.value
    }

    private struct Deleted: Decodable {}
}
