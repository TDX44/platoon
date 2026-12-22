import Foundation
import Observation
import PlatoonCore
import UIKit

/// One report on its way out: the last saves, a fresh roster, the question about
/// anyone unaccounted, then the text. The text is made from the roster as it
/// was then; when that changes the screen says so instead of rewriting it.
@Observable
@MainActor
final class ReportModel: Identifiable {
    enum Phase: Equatable {
        case preparing
        /// The roster could not be refreshed, and why.
        case stale(String)
        /// Named first; the leader decides.
        case unaccounted([Person])
        case ready
    }

    let store: RosterStore
    private(set) var phase = Phase.preparing
    private(set) var people: [Person] = []
    /// When the server said so.
    private(set) var asOf: Date?
    /// The leader went on with a roster that could not be refreshed.
    private(set) var isOld = false
    private(set) var day = ""
    private var context = ReportContext(unitName: "", dateLabel: "", today: "")
    var options: ReportOptions { didSet { history.options = options } }

    private var session: SessionModel { store.session }
    private var history: ReportHistory { session.reports }
    @ObservationIgnored private var round = 0

    init(store: RosterStore) {
        self.store = store
        options = store.session.reports.options
    }

    var text: String { buildReport(people, options: options, context: context) }
    private var payload: ReportPayload { ReportPayload(unitId: store.unitId, unitName: context.unitName, text: text) }
    var saved: ReportHistory.State { history.state(unitId: store.unitId, text: text) }

    // MARK: - Getting there

    func prepare() async {
        round += 1
        let mine = round
        phase = .preparing
        isOld = false
        await session.savesFinished()
        var fresh = false
        var asked = ""
        repeat {
            session.tick()
            asked = session.today
            fresh = await store.refresh()
            session.tick()
        } while fresh && asked != session.today   // midnight in between
        // BY UNIT is drawn from the tree: a platoon added since would be HQ.
        if fresh { await session.refreshUnits() }
        guard mine == round else { return }
        if let why = !fresh ? store.loadError ?? "Can't load the roster right now." : session.unitsError {
            phase = .stale(why)
        } else {
            take()
        }
    }

    /// How old the roster on the phone is; nil when there is none to go on with.
    var oldRosterDate: Date? {
        guard let roster = store.loadedAt else { return nil }
        return min(roster, session.unitsLoadedAt ?? roster)
    }

    /// The leader read how old it is.
    func goOn() {
        guard case .stale = phase, oldRosterDate != nil else { return }
        isOld = true
        take()
    }

    private func take() {
        people = store.people
        asOf = isOld ? oldRosterDate : store.loadedAt
        day = session.today
        let tree = session.unitTree
        context = ReportContext(tree: tree, unitId: store.unitId, unitName: tree.unitById(store.unitId)?.name ?? "", today: day)
        let missing = people.filter { isUnaccounted($0, today: day) }.sorted { rankSort($0, $1) < 0 }
        if missing.isEmpty { show() } else { phase = .unaccounted(missing) }
    }

    func includeUnaccounted() {
        guard case .unaccounted = phase else { return }
        show()
    }

    private func show() {
        phase = .ready
        history.save(payload)
    }

    /// The roster moved on after the text was made.
    var hasChanged: Bool {
        phase == .ready && (session.today != day || buildReport(store.people, options: options, context: context) != text)
    }

    // MARK: - Out of the app

    func copy() {
        UIPasteboard.general.string = text
        history.save(payload)
    }

    func shared() { history.save(payload) }
    func saveAgain() { history.saveAgain(payload) }
}
