import Foundation
import Observation
import PlatoonCore

/// "Mark from a photo or list": what goes to be read, and what became of it. The
/// server reads and marks nobody; the marks go through `CheckModel` like any other.
/// Reading costs the operator money, so a tap is one request, never more.
@Observable
@MainActor
final class QuickMarkModel: Identifiable {
    /// One list that was read.
    struct Result {
        var matched: [Int]
        var lines: [QuickMarkLine]
        /// As they were when their mark was sent, and as it left them.
        var before: [Int: CheckEntry] = [:]
        var saved: [CheckEntry] = []
        /// Accounted for, and not by this list.
        var already: [Int]?
        /// Sent, and nobody knows whether they were saved. Never one that was not sent:
        /// a mark like it on the check would be another leader's.
        var unsure: [CheckMark] = []
        /// Why somebody found on the list is not marked.
        var problem: String?
        var undone = false
        /// What the undo left alone, or why there was none.
        var undoNote: String?

        var savedIds: Set<Int> { Set(saved.map(\.personId)) }
        /// What puts them back.
        var undo: [CheckMark] {
            saved.compactMap { now in before[now.personId].map { CheckMark(undoing: now, to: $0) } }
        }
    }

    let check: CheckModel
    private var session: SessionModel { check.session }

    /// In memory only, and gone with the screen.
    var text = "" {
        didSet { if text != oldValue && !isGone { message = nil } }
    }
    /// The JPEG that is sent; the screen draws this very one.
    private(set) var photo: Data?
    private(set) var isPreparing = false
    private(set) var isReading = false
    /// What went wrong. The text and the photo stay.
    private(set) var message: String?
    /// Seconds until the server takes another one.
    private(set) var wait = 0
    /// The server no longer offers it to this account, or the check is gone.
    private(set) var isGone = false
    private(set) var result: Result?
    private(set) var isSaving = false
    private(set) var isUndoing = false

    /// Moves when a reading is stopped or the screen closed: an answer for an
    /// earlier one marks nobody.
    @ObservationIgnored private var run = 0
    /// Moves with every photo: only the last one picked counts.
    @ObservationIgnored private var load = 0
    @ObservationIgnored private var reading: Task<Void, Never>?
    @ObservationIgnored private var isClosed = false

    /// The server gives up after 26 seconds, and a photo has to get there first.
    static let timeout: TimeInterval = 60

    init(check: CheckModel) { self.check = check }

    var canRead: Bool { !isReading && !isPreparing && !isSaving && wait == 0 && !isGone && check.isOpen && result == nil }
    var isEmpty: Bool { text.isEmpty && photo == nil && !isPreparing }

    // MARK: - The photo

    /// The one it replaces goes first: it must never be sent in the new one's place.
    @discardableResult
    func pick(_ get: @escaping @Sendable () async throws -> Data?) -> Task<Void, Never>? {
        guard !isReading, !isClosed else { return nil }
        removePhoto()
        let mine = load
        isPreparing = true
        return Task { [weak self] in
            var made: Data?
            var why = "That photo could not be opened. If it is in iCloud, the phone needs a connection. Try again."
            if let raw = try? await get() {
                do {
                    made = try await Task.detached(priority: .userInitiated) { try QuickMarkPhoto.jpeg(from: raw) }.value
                    why = "That photo could not be prepared. Try another one."
                } catch {
                    why = "That file could not be read as a photo."
                }
            }
            guard let self, mine == self.load else { return }   // another was picked, or this one removed
            self.isPreparing = false
            self.photo = made
            if made == nil { self.message = why }
        }
    }

    func removePhoto() {
        load += 1
        photo = nil
        isPreparing = false
        if !isGone { message = nil }
    }

    // MARK: - Reading

    @discardableResult
    func read() -> Task<Void, Never>? {
        guard canRead else { return nil }
        if let problem = quickMarkProblem(text, hasPhoto: photo != nil) {
            message = problem
            return nil
        }
        isReading = true
        message = nil
        let mine = run, path = "/api/checks/\(check.checkId)/read-list", api = session.api
        let body = QuickMarkRequest(text: text, image: photo)
        // Weakly: with the screen gone, whatever comes back marks nobody.
        let task = Task { [weak self] in
            do {
                let reply: QuickMarkReply = try await api.once(path, body: body, timeout: Self.timeout)
                guard let self, mine == self.run else { return }
                self.isReading = false
                self.result = Result(matched: reply.matched.map(\.personId), lines: reply.check)
                await self.save()
            } catch {
                guard let self, mine == self.run else { return }
                await self.explain(error)
                if mine == self.run { self.isReading = false }
            }
        }
        reading = task
        return task
    }

    /// Stops waiting. What was typed and the photo stay; the answer, if it still
    /// comes, marks nobody.
    func stop() {
        guard isReading else { return }
        run += 1
        reading?.cancel()
        isReading = false
        message = "Stopped. Nobody was marked."
    }

    private func explain(_ error: Error) async {
        let mine = run
        switch error as? APIError {
        case .rateLimited(let after):
            message = "One moment, the last list is still being read."
            countDown(from: Int((after ?? 5).rounded(.up)))
        case .server(status: 409, _, _):
            // `check_closed`
            await check.reload()
            guard mine == run else { return }
            message = "This check has been closed. Nothing more can be marked on it."
        case .server(status: 413, _, _):
            message = "That is too large to read. Try a smaller photo."
        case .server(status: 404, _, _):
            // The check, or the whole thing.
            let there = await check.isThere()
            guard mine == run else { return }
            switch there {
            case true?:
                isGone = true
                message = "Reading lists is not available for this account any more. Mark them on the check instead."
                session.quickAddGone()
            case false?:
                isGone = true
                message = "This check has been deleted. Nobody was marked."
            case nil: message = "The server can't find this check right now. Nobody was marked. Try again."
            }
        case .decoding: message = "The answer could not be read. Nobody was marked. Try again."
        default:
            guard let said = await session.absorb(error), mine == run else { return }
            if case .server = error as? APIError { message = said } else { message = "\(said) Nobody was marked." }
        }
        Haptics.failed()
    }

    private func countDown(from seconds: Int) {
        wait = max(seconds, 1)
        let end = ContinuousClock.now + .seconds(wait)
        let said = message
        Task { [weak self] in
            while let self, self.wait > 0 {
                try? await Task.sleep(for: .milliseconds(200))
                let left = ContinuousClock.now.duration(to: end)
                self.wait = max(0, Int(left.components.seconds) + (left.components.attoseconds > 0 ? 1 : 0))
            }
            if let self, self.message == said { self.message = nil }
        }
    }

    // MARK: - Marking

    /// Found on the list and not marked yet, as the check stands now.
    var left: [CheckEntry] { rest?.mark ?? [] }

    /// Whoever was found and this list has not marked, as the check stands now.
    private var rest: QuickMarkSort? {
        result.map { r in QuickMarkSort(r.matched.filter { !r.savedIds.contains($0) }, check.entries) }
    }

    /// Another leader may have got to some of them between two tries.
    private func noteAlready(_ rest: QuickMarkSort) {
        let known = result?.already ?? []
        result?.already = known + rest.already.map(\.personId).filter { !known.contains($0) }
    }

    /// Marks whoever was found and still needs it. Again after a failure; a
    /// double tap on that is one save.
    func save() async {
        guard result != nil, !isSaving else { return }
        isSaving = true
        defer { isSaving = false }
        if result?.unsure.isEmpty == false {
            // Look before sending anything twice.
            guard await check.reload() else {
                result?.problem = "Still no connection to see who was marked. Try again."
                return
            }
            settle()
            result?.unsure = []
        }
        guard let sort = rest else { return }
        noteAlready(sort)
        guard !sort.mark.isEmpty else { result?.problem = nil; return }
        let sent = sort.marks
        for e in sort.mark { result?.before[e.personId] = e }
        let did = await check.markAll(sent)
        keep(did.saved)
        result?.unsure = did.unsure
        switch did.outcome {
        case .saved, .sessionEnded: result?.problem = nil
        case .failed(let why): result?.problem = why
        case .changed(let why): result?.problem = "\(did.saved.isEmpty ? "Nobody" : "Not everyone") was marked: \(why)"
        case .unknown:
            result?.problem = "The connection dropped before the server answered. Try again: it looks at what was saved first."
        }
        if isClosed { tell() }
    }

    private func keep(_ saved: [CheckEntry]) {
        guard let have = result?.savedIds else { return }
        result?.saved += saved.filter { !have.contains($0.personId) }
    }

    /// Marks whose answer was lost are saved after all if the check has them.
    func settle() {
        guard let sent = result?.unsure, !sent.isEmpty else { return }
        let there = check.entries.filter { e in sent.contains { checkEntryHolds(e, $0) } }
        guard !there.isEmpty else { return }
        keep(there)
        let ids = Set(there.map(\.personId))
        result?.unsure.removeAll { ids.contains($0.personId) }
        guard result?.unsure.isEmpty == true, let rest else { return }
        noteAlready(rest)
        result?.problem = rest.mark.isEmpty ? nil : "The connection dropped before the rest were sent. Try again."
    }

    /// Somebody the list left open, picked by the leader.
    func markOne(_ personId: Int) async {
        guard let e = check.entry(personId), !e.isDone, !check.saving.contains(personId) else { return }
        await check.mark(personId, "accounted")
    }

    func undo() async {
        guard let r = result, !r.saved.isEmpty, !r.undone, !isSaving, !isUndoing else { return }
        isUndoing = true
        defer { isUndoing = false }
        result?.undoNote = nil
        switch await check.putBack(r.undo, saved: r.saved) {
        case .undone(let kept):
            result?.undone = true
            if kept > 0 { result?.undoNote = Self.keptText(kept) }
        case .unfinished: result?.undoNote = Self.unfinishedText
        case .failed(let why), .changed(let why), .unknown(let why): result?.undoNote = "Not undone: \(why)"
        case .sessionEnded: break
        }
    }

    private static let unfinishedText = "Not everything was undone. Try again."

    private static func keptText(_ kept: Int) -> String {
        "\(kept) changed since by another leader \(kept == 1 ? "was" : "were") left alone."
    }

    // MARK: - Leaving

    func readAnother() {
        guard !isSaving, !isUndoing else { return }
        run += 1
        result = nil
        text = ""
        removePhoto()
    }

    /// Closing while it reads: the answer, when it comes, marks nobody.
    func close() {
        isClosed = true
        run += 1
        reading?.cancel()
        isReading = false
        text = ""
        removePhoto()
    }

    /// Saved after the screen was closed: said on the one that is open now.
    private func tell() {
        guard let r = result else { return }
        let notices = session.notices
        if let problem = r.problem, let first = left.first {
            notices.report(first.personId, "\(left.count) found on the list \(left.count == 1 ? "was" : "were") not marked. \(problem)")
        }
        guard !r.saved.isEmpty else { return }
        notices.confirm("\(r.saved.count) marked accounted for.") { [check] in
            Task {
                switch await check.putBack(r.undo, saved: r.saved) {
                case .undone(let kept): notices.confirm("Undone." + (kept > 0 ? " " + Self.keptText(kept) : ""))
                case .unfinished: notices.report(r.saved[0].personId, Self.unfinishedText)
                case .failed(let why), .changed(let why), .unknown(let why): notices.report(r.saved[0].personId, "Not undone: \(why)")
                case .sessionEnded: break
                }
            }
        }
    }
}
