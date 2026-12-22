import Foundation

// Where a formation is: who is asked in which order, who comes back because
// their answer was not saved, and what the finish screen counts. The order
// itself is formationQueue(). Tests: FormationRunTests.

/// The cards of one formation. The web saves before it moves on, so it only
/// needs an index; here a soldier whose save failed is asked again at the end.
public struct FormationRun: Sendable, Hashable {
    /// Everybody asked, each once. Those before `index` have been answered.
    public private(set) var ids: [Int]
    public private(set) var index = 0
    /// Away before the first card, so never asked (`formationQueue`'s `known`).
    public let known: [Int]

    public init(ids: [Int] = [], known: [Int] = []) {
        self.ids = ids; self.known = known
    }

    public init(_ split: FormationSplit) {
        self.init(ids: split.queue.map(\.id), known: split.known.map(\.id))
    }

    public var isDone: Bool { index >= ids.count }
    public var current: Int? { isDone ? nil : ids[index] }
    public var previous: Int? { index > 0 ? ids[index - 1] : nil }

    public mutating func advance() { index = min(index + 1, ids.count) }
    public mutating func back() { index = max(index - 1, 0) }

    /// An answer did not hold: that soldier goes to the end of the queue. The
    /// one on screen, or still to come, is about to be asked anyway.
    public mutating func askAgain(_ id: Int) {
        guard let at = ids.firstIndex(of: id), at < index else { return }
        ids.append(ids.remove(at: at))
        index -= 1
    }

    /// Everybody but these is done with, and these are asked next, in this order.
    public mutating func askOnly(_ again: [Int]) {
        ids.removeAll { again.contains($0) }
        index = ids.count
        ids += again
    }

    /// Soldiers who left the roster meanwhile take no card.
    public mutating func drop(notIn roster: Set<Int>) {
        let answered = ids.prefix(index).filter(roster.contains)
        ids = answered + ids.dropFirst(index).filter(roster.contains)
        index = answered.count
    }
}

/// `formationTally()`, with the saves still under way counted apart: until the
/// server has answered they are neither here nor away.
public struct FormationTally: Sendable, Hashable {
    public var present = 0
    public var away = 0
    public var unaccounted = 0
    public var saving = 0
    /// Everybody who attends formation: the four above add up to it.
    public var assigned: Int { present + away + unaccounted + saving }

    public init(_ people: [Person], today: String, saving ids: Set<Int> = []) {
        for p in people where !p.noFormation {
            if ids.contains(p.id) { saving += 1 }
            else if p.status != "present" { away += 1 }
            else if p.presentDate == today { present += 1 }
            else { unaccounted += 1 }
        }
    }
}

/// `formationNow(p)`: what the books already say about the soldier on the card,
/// or nil for somebody nobody has answered for. Present is said too, which the
/// web does not: it is what Back shows after an answer.
public func formationNow(_ p: Person, today: String) -> String? {
    if p.status == "present" { return isPresentToday(p, today: today) ? "Now: Present" : nil }
    let range = isSameDayState(p) ? "" : absenceRange(from: p.fromDate, to: p.toDate)
    return "Now: " + [statusLabel(p.status), range].filter { !$0.isEmpty }.joined(separator: ", ")
}

/// The booking a formation answer makes: from today, to today unless the
/// "until when" step gave a later end (`formationMark()`).
public func formationDraft(_ status: String, reason: String = "", to: String = "", today: String) -> AbsenceDraft {
    var draft = AbsenceDraft(today: today)
    draft.status = status
    draft.setTo(to.isEmpty ? today : to)
    draft.reason = reason
    return draft
}
