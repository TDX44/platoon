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
        let sent = await send([mark])
        let outcome = sent.outcome
        if outcome == .saved {
            let undo = sent.saved.map { CheckMark(undoing: $0, to: before) }
            let said = checkResultLabel(result).lowercased()
            notices.resolve(personId)
            notices.confirm("\(who): \(said).") { [self] in
                Task {
                    switch await putBack(undo, saved: sent.saved) {
                    case .undone, .sessionEnded: break
                    case .unfinished: notices.report(personId, "\(who) is still marked \(said) on the check.")
                    case .failed(let why): notices.report(personId, "\(who) is still marked \(said) on the check. \(why)")
                    case .changed(let why): notices.report(personId, "\(who) was not undone: \(why)")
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
        let outcome = await send(marks).outcome
        if outcome == .saved { session.notices.confirm(checkFormationDone(marked: marks.count, asked: asked.count)) }
        return outcome
    }

    /// What became of some marks.
    struct Sent {
        var outcome: Outcome
        /// The soldiers as these marks left them, by what the server answered. With
        /// a later batch refused it is not everybody.
        var saved: [CheckEntry] = []
        /// The batch nobody knows about. Those after it were never sent and are not in it.
        var unsure: [CheckMark] = []
    }

    /// Several at once, from a list.
    func markAll(_ marks: [CheckMark]) async -> Sent { await send(marks) }

    enum UndoOutcome: Equatable {
        /// Put back, except those another leader has changed since.
        case undone(kept: Int)
        /// Refused without a reason the entries show: sending it again would go on for ever.
        case unfinished
        case failed(String)
        case changed(String)
        case unknown(String)
        case sessionEnded
    }

    /// Puts back what `undo` says (`CheckMark(undoing:to:)`), for those still exactly
    /// as `saved` has them: another leader's later mark stands. The list here may be
    /// 20 seconds old, so the server compares too. It refuses a whole request over one
    /// of them, and then the rest go again, for as long as every try leaves fewer.
    func putBack(_ undo: [CheckMark], saved: [CheckEntry]) async -> UndoOutcome {
        var done: Set<Int> = []
        var last = Int.max
        var refused = false
        while true {
            let mine = checkStillMine(saved, entries)
            let back = undo.filter { mine.contains($0.personId) && !done.contains($0.personId) }
            if back.isEmpty { break }
            guard back.count < last else {
                Haptics.failed()
                Task { await reload() }
                return .unfinished
            }
            last = back.count
            let sent = await send(back, undoing: true)
            done.formUnion(sent.saved.map(\.personId))
            switch sent.outcome {
            case .saved: refused = false
            case .changed: refused = true
            case .failed(let why): return .failed(why)
            case .unknown(let why): return .unknown(why)
            case .sessionEnded: return .sessionEnded
            }
        }
        // Left alone: marked by somebody else since. Not who an earlier request, or an
        // earlier tap, has put back.
        let kept = undo.filter { m in
            guard !done.contains(m.personId), let e = entry(m.personId) else { return false }
            return !checkEntryHolds(e, m)
        }.count
        if refused { Task { await reload() } }   // the numbers, which a refusal leaves out
        if kept < undo.count { return .undone(kept: kept) }
        Haptics.failed()
        return .changed("another leader has changed it since.")
    }

    /// Each batch is sent once. Without an answer the check itself says what
    /// was saved. An undo that is refused is not over yet: `putBack` goes on.
    private func send(_ marks: [CheckMark], undoing: Bool = false) async -> Sent {
        let ids = Set(marks.map(\.personId))
        guard saving.isDisjoint(with: ids) else { return Sent(outcome: .failed("Still saving the last mark.")) }
        saving.formUnion(ids)
        return await Task { [self] in
            defer { saving.subtract(ids) }
            var saved: [CheckEntry] = []
            func ended(_ outcome: Outcome) -> Sent { Sent(outcome: outcome, saved: saved) }
            var settled = 0   // in the batches before this one, all saved
            for batch in checkMarkBatches(marks, size: batchSize) {
                defer { settled += batch.count }
                do {
                    let reply: CheckMarksReply = try await session.api.write("POST", "\(path)/marks", body: CheckMarks(marks: batch)).value
                    apply(reply.entries, reply.report)
                    detail.change { $0.check = reply.check }
                    saved += reply.entries
                } catch APIError.markChanged(let now) {
                    // Whose answer is right is for the two of them: never sent again
                    // by itself.
                    apply(now.entries, now.report)
                    if !undoing {
                        Haptics.failed()
                        Task { await reload() }   // the numbers, which this answer leaves out
                    }
                    return ended(.changed("\(checkChangedText(now.entries)). The list is up to date now; \(undoing ? "undo" : "mark") again if you still want to."))
                } catch APIError.server(status: 409, _, _) {
                    // `check_closed`: somebody closed it meanwhile.
                    Haptics.failed()
                    await reload()
                    return ended(.failed("This check has been closed. Nothing more can be marked on it."))
                } catch {
                    Haptics.failed()
                    if error is CancellationError || error as? APIError == .outcomeUnknown {
                        guard let now = try? await detail.ask(fetch) else {
                            return Sent(outcome: .unknown("The connection dropped before the server answered, and the check can't be loaded to see what was saved. Pull down to refresh before you rely on it."),
                                        saved: saved, unsure: batch)
                        }
                        let there = now.entries.filter { e in batch.contains { checkEntryHolds(e, $0) } }
                        saved += there
                        let held = there.count
                        if held == batch.count { continue }
                        // The batches after this one were never sent.
                        let left = marks.count - settled - held
                        return ended(.failed(marks.count == 1 ? "The connection dropped and the mark was not saved. Try again."
                                                              : "The connection dropped and \(left) of \(marks.count) marks \(left == 1 ? "was" : "were") not saved. Try again."))
                    }
                    guard let message = await session.absorb(error) else { return ended(.sessionEnded) }
                    if case .server = error as? APIError { Task { await reload() } }
                    return ended(.failed(message))
                }
            }
            Haptics.answered()
            return ended(.saved)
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
