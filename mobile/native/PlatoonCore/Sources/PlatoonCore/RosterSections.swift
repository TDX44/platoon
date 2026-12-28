import Foundation

// What the accountability roster shows, ported from index.html's render(),
// dashAwayRow() and dashSchedRow(). Tests: RosterSectionsTests.

/// The roster's sections, in the order the web shows them.
public struct RosterSections: Sendable, Hashable {
    /// `isUnaccounted`, by rank. Always shown, always first.
    public var unaccounted: [Person] = []
    /// `isPresentToday`, by rank.
    public var present: [Person] = []
    /// Late, excused, leave + pass, TDY, other, in that order.
    public var away: [Person] = []
    /// Failure to report.
    public var ftr: [Person] = []
    /// Anyone with an absence still to come. They are in one of the sections
    /// above as well; this one is about the future.
    public var scheduled: [Person] = []

    public init() {}
}

/// `render()`'s section lists with its default sort (rank): soonest back first
/// for the dated absences, by rank everywhere else.
///
/// One difference, on purpose: a status the app does not know goes under Away
/// with the "other" rows. The web leaves such a row out of every section, and a
/// soldier the roster silently drops is the one nobody looks for.
public func rosterSections(_ people: [Person], today: String) -> RosterSections {
    func with(_ statuses: String...) -> [Person] { people.filter { statuses.contains($0.status) } }
    var s = RosterSections()
    s.unaccounted = people.filter { isUnaccounted($0, today: today) }.jsSorted(rankSort)
    s.present = people.filter { isPresentToday($0, today: today) }.jsSorted(rankSort)
    s.away = with("late").jsSorted(rankSort)
        + with("excused").jsSorted(rankSort)
        + with("leave", "pass").jsSorted(endDateSort)
        + with("tdy").jsSorted(endDateSort)
        + people.filter { $0.status == "other" || STATUS_LABELS[$0.status] == nil }.jsSorted(endDateSort)
    s.ftr = with("ftr").jsSorted(endDateSort)
    s.scheduled = people.filter { !$0.upcomingEvents.isEmpty }.jsSorted(rankSort)
    return s
}

/// The roster search: rank, last, first and notes, case-insensitive, as
/// `render()` filters. Each word has to match somewhere, so "SGT Boone" works
/// too; the web matches the whole phrase against one field at a time.
public func matchesRosterSearch(_ p: Person, _ term: String) -> Bool {
    let fields = [p.rank, p.last, p.first, p.notes].map { $0.lowercased() }
    return term.lowercased().split(whereSeparator: \.isWhitespace)
        .allSatisfy { word in fields.contains { $0.contains(word) } }
}

/// "SGT Boone": `personLabel(p)`, without the gap when there is no rank.
public func personLabel(_ p: some Ranked) -> String {
    p.rank.isEmpty ? p.last : "\(p.rank) \(p.last)"
}

/// A status in words. An unknown one is shown as the server sent it.
public func statusLabel(_ status: String) -> String {
    STATUS_LABELS[status] ?? (status.isEmpty ? "Unknown" : status)
}

/// "1MAR – 14MAR"; "1MAR" for a single day; "from 1MAR" / "until 14MAR" with one
/// end open; "" with no dates. (The web prints "1MAR – 1MAR" and "1MAR – ".)
public func absenceRange(from: String, to: String) -> String {
    if from == to { return formatDateShort(from) }
    switch (from.isEmpty, to.isEmpty) {
    case (false, false): return "\(formatDateShort(from)) – \(formatDateShort(to))"
    case (false, true): return "from \(formatDateShort(from))"
    case (true, false): return "until \(formatDateShort(to))"
    case (true, true): return ""
    }
}

/// `dashAwayRow()`'s content beside the status badge.
public struct AwayDetail: Sendable, Hashable {
    /// The reason, or "School - Location" for TDY.
    public var notes: String
    /// "" for a same-day late/excused: a today-to-today window says nothing.
    public var range: String
    public var returningToday: Bool
}

public func awayDetail(_ p: Person, today: String) -> AwayDetail {
    let sameDay = isSameDayState(p)
    return AwayDetail(notes: p.notes.jsTrimmed,
                      range: sameDay ? "" : absenceRange(from: p.fromDate, to: p.toDate),
                      returningToday: !sameDay && !p.toDate.isEmpty && p.toDate == today)
}

// MARK: - Marking present

/// What the tick may do for a soldier, given what the server does with it.
public enum MarkPresentPlan: Sendable, Hashable {
    /// Marked already: nothing to send.
    case alreadyPresent
    /// Unaccounted: send it with `only_if_unaccounted`, so a stale roster
    /// cannot end an absence somebody has just booked. Can be undone.
    case guarded
    /// Late, excused, FTR or on an absence that is over today, and now here. No
    /// question asked, but it ends the entry on the server (it stays as
    /// history), so it cannot be undone.
    case arrived
    /// Leave, pass, TDY or another absence with days left, which this ends for
    /// good: ask first, naming it.
    case endsAbsence
}

public func markPresentPlan(_ p: Person, today: String) -> MarkPresentPlan {
    if isPresentToday(p, today: today) { return .alreadyPresent }
    if isUnaccounted(p, today: today) { return .guarded }
    let hasDaysLeft = p.toDate.isEmpty || p.toDate > today
    return ["leave", "pass", "tdy", "other"].contains(p.status) && hasDaysLeft ? .endsAbsence : .arrived
}
