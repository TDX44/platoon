import Foundation
import Observation
import PlatoonCore

/// One formation: whose card is up, what was answered, and what is still being
/// saved. An answer goes through the roster store and the next card comes at
/// once; an answer that did not hold brings its soldier back.
@Observable
@MainActor
final class FormationModel: Identifiable {
    enum Phase: Equatable {
        /// Getting today's roster. Nobody is asked from an older one.
        case loading
        case failed(String)
        case asking
        case finished
    }

    /// Where on a soldier's card.
    enum Step: Equatable {
        case card
        case why
        /// Leave, pass or TDY: until when.
        case until(String)
        /// Excused or other: an optional reason.
        case reason(String)
    }

    enum Busy: Equatable {
        /// An answer that may first need a question, so it is waited for.
        case saving
        /// "Everyone else present", this many settled so far.
        case marking(done: Int, of: Int)
    }

    /// Asked before anything is sent.
    enum Question {
        case replace(Absence, AbsenceDraft, Person)
        case everyone([Int])
        /// "Actually here", with days left on what they are away on.
        case end(RosterStore.EndAbsencePrompt)
    }

    let store: RosterStore
    private(set) var phase = Phase.loading
    private(set) var run = FormationRun()
    private(set) var step = Step.card
    private(set) var busy: Busy?
    var question: Question?
    /// Something that happened to the whole queue, until the next answer.
    private(set) var note: String?
    /// Moves with every card shown, the same soldier's again included.
    private(set) var cardNumber = 0
    /// Answers sent and not settled.
    private(set) var pending: Set<Int> = []
    /// Answers that did not hold, by soldier, and why.
    private(set) var problems: [Int: String] = [:]
    /// The duty day this queue is about.
    private(set) var day = ""

    private var session: SessionModel { store.session }
    /// Moves when the queue is rebuilt: what an older one was waiting for no
    /// longer says anything about this one.
    @ObservationIgnored private var round = 0
    @ObservationIgnored private var shownAt: TimeInterval = -1
    @ObservationIgnored private let uptime: () -> TimeInterval
    /// The second tap of a double tap lands on the next soldier's button. No one
    /// reads a name and answers this fast.
    static let doubleTap: TimeInterval = 0.4
    static let requestsAtOnce = 4

    init(store: RosterStore, uptime: @escaping () -> TimeInterval = { ProcessInfo.processInfo.systemUptime }) {
        self.store = store
        self.uptime = uptime
    }

    // MARK: - The queue

    func start() async { await load(saying: nil) }

    private func load(saying note: String?) async {
        round += 1
        let mine = round
        phase = .loading; step = .card; busy = nil; question = nil
        // A tick from a moment ago is part of the roster this starts from.
        await session.savesFinished()
        var fresh = false
        var asked = ""
        repeat {
            session.tick()
            asked = session.today
            fresh = await store.refresh()
            session.tick()
        } while fresh && asked != session.today   // midnight in between
        guard mine == round else { return }
        guard fresh else {
            phase = .failed(store.loadError ?? "Can't load the roster right now.")
            return
        }
        day = asked
        pending = []; problems = [:]
        let order = session.unitTree.unitTreeOrder(store.unitId)
        run = FormationRun(formationQueue(store.people, today: day, groupOf: formationGroupOf(order: order)))
        self.note = note
        phase = .asking
        showCard()
    }

    /// Yesterday's marks no longer count, on this screen either.
    @discardableResult
    func dayChanged() -> Task<Void, Never>? {
        guard phase == .asking || phase == .finished, session.today != day else { return nil }
        phase = .loading
        let label = session.dutyDay.label(for: session.today)
        return Task { await load(saying: "It's a new duty day, \(label). The queue starts again from today's roster.") }
    }

    /// The screen is gone. What is still being saved goes on, the rest of
    /// "Everyone else present" included, and what fails is said on the roster.
    func close() { round += 1 }

    var current: Person? { run.current.flatMap(store.person) }
    var previous: Person? { run.previous.flatMap(store.person) }
    func isSaving(_ id: Int) -> Bool { pending.contains(id) || store.saving.contains(id) }

    /// Still to come although they were answered: their save failed.
    var comingBack: [Person] {
        run.ids.dropFirst(run.index + 1).filter { problems[$0] != nil }.compactMap(store.person)
    }

    /// Who "Everyone else present" would mark: never anybody away, nor an
    /// answer that is still being saved.
    var remaining: [Person] {
        formationRemaining(ids: run.ids, index: run.index, people: store.people, today: day).filter { !isSaving($0.id) }
    }

    /// Brings up the card at the index, or the finish screen after the last.
    /// Also after a refresh: soldiers who left the roster take no card.
    private func showCard() {
        run.drop(notIn: Set(store.people.map(\.id)))
        step = .card
        cardNumber += 1
        shownAt = uptime()
        if run.isDone { finish() }
    }

    func rosterChanged() {
        if phase == .asking, busy == nil, current == nil { showCard() }
    }

    private func next() {
        note = nil
        Haptics.answered()
        run.advance()
        showCard()
    }

    private func finish() {
        phase = .finished
        if pending.isEmpty { checkRoster() }
    }

    /// The finish screen counts what the server has, other leaders' marks too.
    private func checkRoster() {
        Task { await store.refresh() }
    }

    // MARK: - Taps

    /// False for the second tap of a double tap.
    func acceptsTap() -> Bool { uptime() - shownAt >= Self.doubleTap }

    /// The soldier a tap on this step is about, or nil when it must not count.
    private func tapped(on steps: Step...) -> Person? {
        guard phase == .asking, busy == nil, acceptsTap(), steps.contains(step), onToday(),
              let p = current, !isSaving(p.id) else { return nil }
        return p
    }

    private func onToday() -> Bool {
        session.tick()
        guard session.today != day else { return true }
        dayChanged()
        return false
    }

    private func show(_ new: Step) {
        step = new
        shownAt = uptime()
    }

    /// The step before this one, then the soldier before this one: from the
    /// finish screen, the last one asked.
    func back() {
        guard phase == .asking || phase == .finished, busy == nil, acceptsTap(), onToday() else { return }
        switch step {
        case .until, .reason: show(.why)
        case .why: show(.card)
        case .card:
            guard run.previous != nil else { return }
            note = nil
            run.back()
            phase = .asking
            showCard()
        }
    }

    func notHere() {
        if tapped(on: .card) != nil { show(.why) }
    }

    func present() {
        guard let p = tapped(on: .card) else { return }
        if isPresentToday(p, today: day) { return accept(p.id) }
        guard let task = markHere(p) else { return }
        track(p.id, task)
        next()
    }

    /// The leader is looking at them, and the card says what they are on: no
    /// question, as on the website. The mark still names the absence it ends,
    /// so one booked meanwhile is refused.
    private func markHere(_ p: Person) -> Task<RosterStore.MarkResult, Never>? {
        guard p.status == "present" else { return store.endAbsence(RosterStore.EndAbsencePrompt(person: p), quietly: true) }
        guard case .started(let task) = store.markPresent(p.id, quietly: true) else { return nil }
        return task
    }

    /// The soldier stays as the books have them. A save still under way is left
    /// to finish: if it fails they come back all the same.
    func keep() {
        guard phase == .asking, busy == nil, acceptsTap(), step == .card, onToday(), let p = current else { return }
        if isSaving(p.id) { next() } else { accept(p.id) }
    }

    private func accept(_ id: Int) {
        problems[id] = nil
        session.notices.resolve(id)
        next()
    }

    /// Late and FTR save on the tap; the others have one more step.
    func pick(_ status: String) {
        guard let p = tapped(on: .why) else { return }
        if FORMATION_MULTI_DAY.contains(status) { show(.until(status)) }
        else if REASON_FIELDS[status] != nil { show(.reason(status)) }
        else { book(p, formationDraft(status, today: day)) }
    }

    /// "" for today only.
    func pickEnd(_ to: String) {
        guard case .until(let status) = step, let p = tapped(on: step),
              case .to(let end) = formationToDate(today: day, picked: to) else { return }
        book(p, formationDraft(status, to: end, today: day))
    }

    /// "" for none given.
    func pickReason(_ reason: String) {
        guard case .reason(let status) = step, let p = tapped(on: step) else { return }
        book(p, formationDraft(status, reason: reason, today: day))
    }

    // MARK: - Saving

    private func track(_ id: Int, _ task: Task<RosterStore.MarkResult, Never>) {
        pending.insert(id)
        problems[id] = nil
        let mine = round
        Task {
            switch await task.value {
            case .saved, .sessionEnded: settle(id, nil, mine)
            case .refused(let why), .failed(let why), .unknown(let why): settle(id, why, mine)
            }
        }
    }

    private func book(_ p: Person, _ draft: AbsenceDraft) {
        // Away already: this may end what is running, and that is a question
        // for now, while the soldier's card is up.
        guard p.status == "present" else { return bookHere(p, draft, ending: nil) }
        pending.insert(p.id)
        problems[p.id] = nil
        let mine = round
        let body = draft.payload(today: day)
        var shown = p
        shown.status = body.status; shown.fromDate = body.fromDate; shown.toDate = body.toDate; shown.notes = body.notes
        Task {
            let outcome = await store.save(draft, for: p.id, quietly: true, showing: shown)
            if case .wouldEnd = outcome { await store.refresh() }
            settle(p.id, failure(outcome, p, draft), mine)
        }
        next()
    }

    private func bookHere(_ p: Person, _ draft: AbsenceDraft, ending acknowledged: Absence?) {
        busy = .saving
        let mine = round
        Task {
            let outcome = await store.save(draft, for: p.id, ending: acknowledged, quietly: true)
            if case .wouldEnd(let running) = outcome, mine == round {
                busy = nil
                question = .replace(running, draft, p)
                return
            }
            let why = failure(outcome, p, draft)
            guard mine == round else { return }
            busy = nil
            problems[p.id] = why
            if why != nil { show(.card) } else if outcome != .sessionEnded { next() }
        }
    }

    /// Why a booking did not hold, told to the notices too; nil when it did.
    private func failure(_ outcome: RosterStore.SaveOutcome, _ p: Person, _ draft: AbsenceDraft) -> String? {
        let who = personLabel(p)
        let what = "\(who) was not booked as \(statusLabel(draft.status))."
        let why: String
        switch outcome {
        case .saved, .sessionEnded: return nil
        case .wouldEnd(let running): why = "\(what) On the roster now: \(absenceTitle(running))."
        case .failed(let message): why = "\(what) \(message)"
        case .unknown(let message):
            // The roster was asked again. If it has this very absence, it held.
            let w = draft.window(today: draft.from)
            if let row = store.person(p.id), row.status == draft.status, row.fromDate == w.from, row.toDate == w.to { return nil }
            why = "\(who), \(statusLabel(draft.status)): \(message)"
        }
        session.notices.report(p.id, why)
        return why
    }

    private func settle(_ id: Int, _ problem: String?, _ mine: Int) {
        guard mine == round else { return }
        pending.remove(id)
        problems[id] = problem
        if problem != nil, phase == .asking { run.askAgain(id) }
        if phase == .finished, pending.isEmpty { checkRoster() }
    }

    // MARK: - The questions' answers

    func endAndBook(_ running: Absence, _ draft: AbsenceDraft, _ p: Person) {
        guard onToday(), busy == nil, run.current == p.id else { return }
        bookHere(p, draft, ending: running)
    }

    func askEveryone() {
        guard phase == .asking, step == .card, busy == nil, acceptsTap(), onToday() else { return }
        let rest = remaining
        if rest.count > 1 { question = .everyone(rest.map(\.id)) }
    }

    /// Marks those the question counted, a few at a time. The leader has said
    /// yes to all of them, so leaving the screen stops nobody's mark; only a new
    /// duty day does: that was not what they agreed to.
    @discardableResult
    func everyonePresent(_ asked: [Int]) -> Task<Void, Never>? {
        guard phase == .asking, busy == nil, onToday() else { return nil }
        let rest = remaining.map(\.id).filter(asked.contains)
        guard !rest.isEmpty else { return nil }
        let mine = round
        let confirmedOn = day
        busy = .marking(done: 0, of: rest.count)
        return Task {
            var waiting = rest[...]
            var done = 0
            var marked = 0
            var failed: [Int: String] = [:]
            let workers = (0..<Self.requestsAtOnce).map { _ in
                Task {
                    while true {
                        session.tick()
                        guard session.today == confirmedOn, let id = waiting.popFirst() else { break }
                        // Anything but "started" is somebody accounted for since.
                        if case .started(let task) = store.markPresent(id, quietly: true) {
                            switch await task.value {
                            case .saved: marked += 1
                            // Newly away. They were not part of the question.
                            case .refused: session.notices.resolve(id)
                            case .failed(let why), .unknown(let why): failed[id] = why
                            case .sessionEnded: waiting = []
                            }
                        }
                        done += 1
                        if mine == round { busy = .marking(done: done, of: rest.count) }
                    }
                }
            }
            for worker in workers { await worker.value }
            guard mine == round else { return }
            busy = nil
            for id in rest { problems[id] = failed[id] }
            run.askOnly(run.ids.filter { problems[$0] != nil })
            let left = rest.count - marked - failed.count
            note = failed.isEmpty
                ? "\(marked) marked present." + (left > 0 ? " \(left) already accounted for or newly away; left unchanged." : "")
                : "\(failed.count) could not be marked present. They are asked here one by one."
            showCard()
        }
    }

    // MARK: - The finish screen

    var tally: FormationTally {
        FormationTally(store.people, today: day, saving: pending.union(store.saving))
    }

    /// Nobody has an answer for them that the server took.
    var unanswered: [Person] {
        store.people.filter { p in
            !isSaving(p.id) && (problems[p.id] != nil || (!p.noFormation && isUnaccounted(p, today: day)))
        }.sorted { rankSort($0, $1) < 0 }
    }

    /// On the books before the first card, and still away.
    var known: [Person] {
        run.known.compactMap(store.person).filter { $0.status != "present" && problems[$0.id] == nil }
    }

    var isComplete: Bool { tally.saving == 0 && tally.unaccounted == 0 && unanswered.isEmpty }

    func ask(_ people: [Person]) {
        guard phase == .finished, acceptsTap(), onToday(), !people.isEmpty else { return }
        note = nil
        run.askOnly(people.map(\.id))
        phase = .asking
        showCard()
    }

    /// One tap in a list of names, not a card about one soldier: with days left
    /// it ends their leave for good, so it asks first, as the roster does.
    func actuallyHere(_ p: Person) {
        guard phase == .finished, acceptsTap(), onToday(), !isSaving(p.id) else { return }
        if markPresentPlan(p, today: day) == .endsAbsence {
            question = .end(RosterStore.EndAbsencePrompt(person: p))
        } else {
            bringBack(p)
        }
    }

    /// Yes to the question. It names the absence that was asked about: with
    /// another one booked meanwhile, the server refuses.
    func endAndMark(_ prompt: RosterStore.EndAbsencePrompt) {
        guard phase == .finished, onToday(), !isSaving(prompt.person.id) else { return }
        bringBack(prompt.person)
    }

    private func bringBack(_ p: Person) {
        guard let task = markHere(p) else { return }
        shownAt = uptime()   // the next row slides under the finger
        track(p.id, task)
    }
}
