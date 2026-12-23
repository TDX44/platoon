import Foundation

// Roster rules ported from index.html. The JS is the specification:
// tests/test_formation_order.py and tests/test_report_js.py run it under node,
// and Tests/PlatoonCoreTests port their cases. Change both.

/// `RANK_ORDER`: senior first. A rank not on the list sorts before all of
/// them (its index is -1, exactly as in the JS).
public let RANK_ORDER: [String] = [
    "COL", "LTC", "MAJ", "CPT", "1LT", "2LT",
    "CW5", "CW4", "CW3", "CW2", "WO1",
    "CSM", "SGM", "1SG", "MSG", "SFC", "SSG", "SGT", "CPL",
    "SPC", "PFC", "PV2", "PVT",
]

/// `STATUS_LABELS`.
public let STATUS_LABELS: [String: String] = [
    "present": "Present", "leave": "Leave", "pass": "Pass", "tdy": "TDY", "other": "Other",
    "ftr": "FTR", "late": "Late", "excused": "Excused",
]

/// Anybody with a rank and a name: a roster row, a directory row, somebody on
/// the availability answer.
public protocol Ranked {
    var rank: String { get }
    var last: String { get }
    var first: String { get }
}

extension Person: Ranked {}

/// `rankSort(a, b)`: rank (senior first), then last name (`localeCompare`).
/// Negative, zero or positive, like the JS comparator.
public func rankSort<T: Ranked>(_ a: T, _ b: T) -> Int {
    let ai = RANK_ORDER.firstIndex(of: a.rank) ?? -1
    let bi = RANK_ORDER.firstIndex(of: b.rank) ?? -1
    if ai != bi { return ai - bi }
    return jsLocaleCompare(a.last, b.last)
}

/// `endDateSort(a, b)`: soonest end date first (open-ended last), then rank.
public func endDateSort(_ a: Person, _ b: Person) -> Int {
    let aDate = a.toDate.isEmpty ? "9999-12-31" : a.toDate
    let bDate = b.toDate.isEmpty ? "9999-12-31" : b.toDate
    if aDate != bDate { return jsLocaleCompare(aDate, bDate) }
    return rankSort(a, b)
}

/// `isUnaccounted(p)`: present status but not marked present on the duty day.
public func isUnaccounted(_ p: Person, today: String) -> Bool {
    p.status == "present" && p.presentDate != today
}

/// `isPresentToday(p)`.
public func isPresentToday(_ p: Person, today: String) -> Bool {
    p.status == "present" && p.presentDate == today
}

/// `isSameDayState(p)`: late/excused booked today-to-today. The roster and
/// the report drop the date range for these.
public func isSameDayState(_ p: Person) -> Bool {
    (p.status == "late" || p.status == "excused") && !p.fromDate.isEmpty && p.fromDate == p.toDate
}

/// `lastFirst(p)`: "Last, First", or "Last" with no first name.
public func lastFirst(_ p: some Ranked) -> String {
    p.first.isEmpty ? p.last : "\(p.last), \(p.first)"
}

/// "SGT Boone, Riley": how a row names somebody.
public func fullLabel(_ p: some Ranked) -> String {
    p.rank.isEmpty ? lastFirst(p) : "\(p.rank) \(lastFirst(p))"
}

/// One entry of `REASON_FIELDS`: the free-text reason box for a status.
public struct ReasonField: Sendable, Hashable {
    public let label: String
    public let placeholder: String
    /// Suggestions offered under the box.
    public let options: [String]
}

/// `REASON_FIELDS`, verbatim: the statuses whose reason is free text and how
/// the box is worded. Late deliberately has none.
public let REASON_FIELDS: [String: ReasonField] = [
    "other": ReasonField(
        label: "Category",
        placeholder: "e.g. Quarters, Staff Duty Recovery",
        options: ["Quarters", "Staff Duty Recovery", "CQ Recovery", "Appointment", "Detail"]),
    "excused": ReasonField(
        label: "Excused for",
        placeholder: "e.g. Sick call, appointment",
        options: ["Sick call", "Medical appointment", "Dental appointment",
                  "Family emergency", "Religious service", "Excused by CoC"]),
]

// MARK: - Formation mode

/// `FORMATION_MULTI_DAY`: the formation answers that ask "until when".
public let FORMATION_MULTI_DAY: [String] = ["leave", "pass", "tdy"]

/// `FORMATION_REASONS`: the answer buttons, in the order they are shown.
public let FORMATION_REASONS: [String] = ["late", "excused", "leave", "pass", "tdy", "other", "ftr"]

/// The result of `formationToDate`: the `to_date` to book, or an error to show.
public enum FormationToDate: Sendable, Hashable {
    case to(String)
    case error(String)
}

/// `formationToDate(todayStr, picked)`: no pick means today only; a pick must
/// be a YYYY-MM-DD on or after today.
public func formationToDate(today: String, picked: String) -> FormationToDate {
    if picked.isEmpty { return .to(today) }
    if !isYMDShape(picked) { return .error("Pick a date from the calendar.") }
    if picked < today { return .error("The end date cannot be before today.") }
    return .to(picked)
}

/// `/^\d{4}-\d{2}-\d{2}$/` (ASCII digits, nothing after).
func isYMDShape(_ s: String) -> Bool {
    let c = Array(s)
    guard c.count == 10 else { return false }
    for (i, ch) in c.enumerated() {
        if i == 4 || i == 7 { if ch != "-" { return false } } else if !isASCIIDigit(ch) { return false }
    }
    return true
}

/// `formationQueue()`'s answer: who gets asked, in order, and who is already
/// away on a current absence (shown on the finish screen).
public struct FormationSplit: Sendable, Hashable {
    public var queue: [Person]
    public var known: [Person]
}

/// `formationQueue(people, todayStr, groupOf)`: the whole rule about who is
/// asked at formation. `no_formation` soldiers are skipped entirely; anyone
/// not "present" is `known`; anyone already marked today is skipped. The
/// queue is ordered by `groupOf` (tree position), then `rankSort`.
public func formationQueue(_ people: [Person], today: String,
                           groupOf: (Person) -> Int = { _ in 0 }) -> FormationSplit {
    var queue: [Person] = [], known: [Person] = []
    for p in people {
        if p.noFormation { continue }
        if p.status != "present" { known.append(p); continue }
        if p.presentDate == today { continue }
        queue.append(p)
    }
    let byGroup: (Person, Person) -> Int = { a, b in
        let g = groupOf(a) - groupOf(b)
        return g != 0 ? g : rankSort(a, b)
    }
    return FormationSplit(queue: queue.jsSorted(byGroup), known: known.jsSorted(rankSort))
}

/// The `groupOf` the web app passes at a unit: the soldier's unit's
/// depth-first position under the formation's unit (`unitTreeOrder`), and
/// anyone in a unit outside that tree after all of them.
public func formationGroupOf(order: [Int: Int]) -> (Person) -> Int {
    { p in order[p.unitId] ?? order.count }
}

/// `formationRemaining()`, made pure: who "Everyone else present" would mark.
/// `ids` is the formation queue's ids, `index` the card being shown; the rest
/// of the queue that is still unaccounted, looked up on the current roster.
public func formationRemaining(ids: [Int], index: Int, people: [Person], today: String) -> [Person] {
    let start = max(0, min(index, ids.count))
    return ids[start...].compactMap { id in people.first { $0.id == id } }
        .filter { isUnaccounted($0, today: today) }
}
