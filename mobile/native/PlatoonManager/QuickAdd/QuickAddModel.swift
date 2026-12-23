import Foundation
import Observation
import PlatoonCore

/// Quick add, from a sentence to reviewed absences. The server reads the text
/// and books nothing; each absence is saved by the leader, in the ordinary form.
/// Every reading costs the operator money, so a tap is one request, never more.
@Observable
@MainActor
final class QuickAddModel: Identifiable {
    /// One absence to look at. `person` is nil until somebody says who it is.
    struct Item: Identifiable {
        let id: Int
        let proposal: QuickProposal
        var person: Person?
    }

    let store: RosterStore
    private var session: SessionModel { store.session }

    /// In memory only, and gone with the screen.
    var text = "" {
        didSet { if text != oldValue && !isGone { message = nil } }
    }
    private(set) var isReading = false
    /// What went wrong, or that nothing was found. The text stays.
    private(set) var message: String?
    /// Seconds until the server takes another one.
    private(set) var wait = 0
    /// The server no longer offers it to this account.
    private(set) var isGone = false

    private(set) var items: [Item] = []
    private(set) var index = 0
    private(set) var savedCount = 0
    /// Every absence was saved or skipped.
    private(set) var isFinished = false

    init(store: RosterStore) {
        self.store = store
    }

    var current: Item? { items.indices.contains(index) ? items[index] : nil }
    var position: String { "\(index + 1) of \(items.count)" }
    /// Not saved and not skipped yet, the one on screen included.
    var left: Int { items.count - index }
    var canRead: Bool { !isReading && wait == 0 && !isGone && current == nil }

    /// Whose names go along with the text.
    var unitName: String { session.unitTree.unitById(store.unitId)?.name ?? "this unit" }

    func loadRoster() async {
        if store.needsRefresh { await store.refresh() }
    }

    // MARK: - Reading

    @discardableResult
    func read() -> Task<Void, Never>? {
        guard canRead else { return nil }
        if let problem = quickAddProblem(text) {
            message = problem
            return nil
        }
        isReading = true
        message = nil
        let body = QuickAddRequest(text: text.trimmingCharacters(in: .whitespacesAndNewlines), unitId: store.unitId)
        return Task {
            defer { isReading = false }
            do {
                let reply: QuickAddReply = try await session.api.once("/api/absences/quick", body: body)
                guard !reply.proposals.isEmpty else {
                    message = "Could not find an absence in that. Try naming the soldier and the dates."
                    return
                }
                await loadRoster()
                index = 0
                savedCount = 0
                items = reply.proposals.enumerated().map { i, p in
                    Item(id: i, proposal: p, person: p.personId.flatMap(store.person))
                }
            } catch {
                await explain(error)
            }
        }
    }

    private func explain(_ error: Error) async {
        guard let said = await session.absorb(error) else { return }
        switch error as? APIError {
        case .rateLimited(let after):
            message = "One moment, the last one is still being read."
            countDown(from: Int((after ?? 5).rounded(.up)))
        case .server(status: 404, _, _):
            isGone = true
            message = "Quick add is not available for this account any more. Use Set status on the soldier instead."
            session.quickAddGone()
        case .server: message = said
        case .decoding: message = "The answer could not be read. Nothing was booked. Try again."
        default: message = "\(said) Nothing was booked."
        }
        Haptics.failed()
    }

    private func countDown(from seconds: Int) {
        wait = max(seconds, 1)
        let end = ContinuousClock.now + .seconds(wait)
        Task { [weak self] in
            while let self, self.wait > 0 {
                try? await Task.sleep(for: .milliseconds(200))
                let left = ContinuousClock.now.duration(to: end)
                self.wait = max(0, Int(left.components.seconds) + (left.components.attoseconds > 0 ? 1 : 0))
            }
            self?.message = nil
        }
    }

    // MARK: - Reviewing

    func choose(_ person: Person) {
        guard items.indices.contains(index) else { return }
        items[index].person = person
    }

    func saved() { savedCount += 1; next() }
    func skip() { next() }

    private func next() {
        index += 1
        guard index >= items.count else { return }
        isFinished = true
        let skipped = items.count - savedCount
        // One that was saved has said so already.
        guard items.count > 1 || skipped > 0 else { return }
        store.notices.confirm(savedCount == 0 ? "Nothing was saved."
            : "\(savedCount) \(savedCount == 1 ? "absence" : "absences") saved" + (skipped > 0 ? ", \(skipped) skipped." : "."))
    }
}
