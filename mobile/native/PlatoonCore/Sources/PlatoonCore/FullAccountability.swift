import Foundation

// Full accountability (a "100% check"): `/api/checks` and the rules the screen
// shows it by. Spec: docs/superpowers/specs/2026-12-27-full-accountability-design.md.
// The report text is the server's (`full_accountability.py`) and is never made
// here. Tests: FullAccountabilityTests.

/// `pending`, `accounted`, `help`, `unreached`.
public let CHECK_RESULTS: [String] = ["pending", "accounted", "help", "unreached"]
/// The ways somebody was reached. `formation` is only ever the bulk mark.
public let CHECK_METHODS: [String] = ["in_person", "phone", "text", "formation", "other"]
/// The ones a leader picks by hand.
public let CHECK_PICKED_METHODS: [String] = ["in_person", "phone", "text", "other"]
/// The server refuses a longer note.
public let CHECK_NOTE_MAX_LEN = 200
public let CHECK_TITLE_MAX_LEN = 80
/// One request carries at most this many marks.
public let CHECK_MARKS_MAX = 500

public func checkResultLabel(_ result: String) -> String {
    switch result {
    case "pending": return "Pending"
    case "accounted": return "Accounted"
    case "help": return "Needs help"
    case "unreached": return "Not reached"
    default: return result
    }
}

public func checkMethodLabel(_ method: String) -> String {
    switch method {
    case "in_person": return "In person"
    case "phone": return "Phone"
    case "text": return "Text"
    case "formation": return "Formation"
    case "other": return "Other"
    default: return method
    }
}

/// Counted as the server counts, in code points.
public func checkNoteCut(_ note: String) -> String {
    let scalars = note.jsTrimmed.unicodeScalars
    return String(String.UnicodeScalarView(scalars.prefix(CHECK_NOTE_MAX_LEN)))
}

public func checkTitleCut(_ title: String) -> String {
    let scalars = title.jsTrimmed.unicodeScalars
    return String(String.UnicodeScalarView(scalars.prefix(CHECK_TITLE_MAX_LEN)))
}

/// The check-wide numbers. `accounted` leaves out `help`.
public struct CheckCounts: Codable, Sendable, Hashable {
    public var total: Int
    public var accounted: Int
    public var help: Int
    public var unreached: Int
    public var pending: Int

    public init(total: Int = 0, accounted: Int = 0, help: Int = 0, unreached: Int = 0, pending: Int = 0) {
        self.total = total; self.accounted = accounted; self.help = help; self.unreached = unreached; self.pending = pending
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        total = c.lenient(Int.self, .total) ?? 0
        accounted = c.lenient(Int.self, .accounted) ?? 0
        help = c.lenient(Int.self, .help) ?? 0
        unreached = c.lenient(Int.self, .unreached) ?? 0
        pending = c.lenient(Int.self, .pending) ?? 0
    }

    /// Counted from entries, as `full_accountability.counts()` does.
    public init(_ entries: [CheckEntry]) {
        self.init(total: entries.count,
                  accounted: entries.filter { $0.result == "accounted" }.count,
                  help: entries.filter { $0.result == "help" }.count,
                  unreached: entries.filter { $0.result == "unreached" }.count,
                  pending: entries.filter { $0.result != "accounted" && $0.result != "help" && $0.result != "unreached" }.count)
    }

    /// "Accounted for" on screen: reached, whether or not they need help.
    public var accountedFor: Int { accounted + help }
    /// Still to do: not checked, or tried and not reached.
    public var toDo: Int { pending + unreached }
    public var isComplete: Bool { toDo == 0 }
    public var percent: Int { total == 0 ? 0 : accountedFor * 100 / total }
}

/// A check as `/api/checks` lists it.
public struct CheckSummary: Codable, Sendable, Hashable, Identifiable {
    public var id: Int
    public var unitId: Int
    public var unitName: String
    public var title: String
    public var startedBy: String
    /// "YYYY-MM-DD HH:MM:SS" on the organization's clock.
    public var startedAt: String
    public var closedBy: String
    public var closedAt: String
    public var open: Bool
    public var counts: CheckCounts
    public var canClose: Bool
    public var canDelete: Bool
    /// Where it stands to the unit that was asked about: "own", "above" or
    /// "below". Only on a list, and only from a server that sends it; read it
    /// through `CheckList.scope`.
    public var scope: String?

    enum CodingKeys: String, CodingKey {
        case id, title, open, counts, scope
        case unitId = "unit_id"
        case unitName = "unit_name"
        case startedBy = "started_by"
        case startedAt = "started_at"
        case closedBy = "closed_by"
        case closedAt = "closed_at"
        case canClose = "can_close"
        case canDelete = "can_delete"
    }

    public init(id: Int, unitId: Int, unitName: String = "", title: String = "", startedBy: String = "",
                startedAt: String = "", closedBy: String = "", closedAt: String = "", open: Bool = true,
                counts: CheckCounts = CheckCounts(), canClose: Bool = true, canDelete: Bool = true, scope: String? = nil) {
        self.id = id; self.unitId = unitId; self.unitName = unitName; self.title = title
        self.startedBy = startedBy; self.startedAt = startedAt; self.closedBy = closedBy; self.closedAt = closedAt
        self.open = open; self.counts = counts; self.canClose = canClose; self.canDelete = canDelete; self.scope = scope
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(Int.self, forKey: .id)
        unitId = c.lenient(Int.self, .unitId) ?? 0
        unitName = c.lenient(String.self, .unitName) ?? ""
        title = c.lenient(String.self, .title) ?? ""
        startedBy = c.lenient(String.self, .startedBy) ?? ""
        startedAt = c.lenient(String.self, .startedAt) ?? ""
        closedBy = c.lenient(String.self, .closedBy) ?? ""
        closedAt = c.lenient(String.self, .closedAt) ?? ""
        // `closed_at` is the record; `open` only says it again.
        open = c.lenient(Bool.self, .open) ?? closedAt.isEmpty
        counts = c.lenient(CheckCounts.self, .counts) ?? CheckCounts()
        canClose = c.lenient(Bool.self, .canClose) ?? false
        canDelete = c.lenient(Bool.self, .canDelete) ?? false
        scope = c.lenient(String.self, .scope)
    }

    /// "Holiday block leave", or the unit's name for a check without a title.
    public var name: String { title.isEmpty ? "Full accountability" : title }
}

/// One soldier on a check, with a snapshot of their roster status.
public struct CheckEntry: Codable, Sendable, Hashable, Identifiable, Ranked {
    public var personId: Int
    public var unitId: Int
    public var unitName: String
    public var rank: String
    public var last: String
    public var first: String
    public var status: String
    public var fromDate: String
    public var toDate: String
    public var detail: String
    public var result: String
    public var method: String
    public var note: String
    public var markedBy: String
    public var markedAt: String
    /// Marked present at today's formation (open checks only).
    public var presentToday: Bool

    public var id: Int { personId }

    enum CodingKeys: String, CodingKey {
        case rank, last, first, status, detail, result, method, note
        case personId = "person_id"
        case unitId = "unit_id"
        case unitName = "unit_name"
        case fromDate = "from_date"
        case toDate = "to_date"
        case markedBy = "marked_by"
        case markedAt = "marked_at"
        case presentToday = "present_today"
    }

    public init(personId: Int, unitId: Int, unitName: String = "", rank: String = "", last: String = "", first: String = "",
                status: String = "present", fromDate: String = "", toDate: String = "", detail: String = "",
                result: String = "pending", method: String = "", note: String = "", markedBy: String = "",
                markedAt: String = "", presentToday: Bool = false) {
        self.personId = personId; self.unitId = unitId; self.unitName = unitName
        self.rank = rank; self.last = last; self.first = first
        self.status = status; self.fromDate = fromDate; self.toDate = toDate; self.detail = detail
        self.result = result; self.method = method; self.note = note
        self.markedBy = markedBy; self.markedAt = markedAt; self.presentToday = presentToday
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        personId = try c.decode(Int.self, forKey: .personId)
        unitId = c.lenient(Int.self, .unitId) ?? 0
        unitName = c.lenient(String.self, .unitName) ?? ""
        rank = c.lenient(String.self, .rank) ?? ""
        last = c.lenient(String.self, .last) ?? ""
        first = c.lenient(String.self, .first) ?? ""
        status = c.lenient(String.self, .status) ?? ""
        fromDate = c.lenient(String.self, .fromDate) ?? ""
        toDate = c.lenient(String.self, .toDate) ?? ""
        detail = c.lenient(String.self, .detail) ?? ""
        // An unknown result is somebody still to check, never one who is done.
        let r = c.lenient(String.self, .result) ?? ""
        result = CHECK_RESULTS.contains(r) ? r : "pending"
        method = c.lenient(String.self, .method) ?? ""
        note = c.lenient(String.self, .note) ?? ""
        markedBy = c.lenient(String.self, .markedBy) ?? ""
        markedAt = c.lenient(String.self, .markedAt) ?? ""
        presentToday = c.lenient(Bool.self, .presentToday) ?? false
    }

    public var isDone: Bool { result == "accounted" || result == "help" }
}

/// `GET /api/checks?unit=`.
public struct CheckList: Codable, Sendable, Hashable {
    public var open: [CheckSummary]
    public var history: [CheckSummary]

    public init(open: [CheckSummary] = [], history: [CheckSummary] = []) { self.open = open; self.history = history }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        open = c.lenient([CheckSummary].self, .open) ?? []
        history = c.lenient([CheckSummary].self, .history) ?? []
    }

    /// Where an open check stands to the unit this list was asked for. A server
    /// that does not say lists only checks on the unit, above it or below it,
    /// so whatever is not in the unit's own subtree is above.
    public func scope(_ check: CheckSummary, of unitId: Int, in tree: UnitTree) -> CheckScope {
        if let said = check.scope.flatMap(CheckScope.init) { return said }
        if check.unitId == unitId { return .own }
        return tree.unitSubtree(unitId).contains(check.unitId) ? .below : .above
    }

    /// `fullAccMine()`: the open check a unit works on: its own, else the nearest above, which is
    /// the first the server lists. Never one below: that covers only a part.
    public func current(for unitId: Int, in tree: UnitTree) -> CheckSummary? {
        open.first { scope($0, of: unitId, in: tree) == .own } ?? open.first { scope($0, of: unitId, in: tree) == .above }
    }
}

public enum CheckScope: String, Sendable, Hashable { case own, above, below }

/// Another open check with some of the same soldiers (`also_open`).
public struct CheckLink: Codable, Sendable, Hashable, Identifiable {
    public var id: Int
    public var unitId: Int
    public var unitName: String
    public var title: String

    enum CodingKeys: String, CodingKey {
        case id, title
        case unitId = "unit_id"
        case unitName = "unit_name"
    }

    public init(id: Int, unitId: Int, unitName: String = "", title: String = "") {
        self.id = id; self.unitId = unitId; self.unitName = unitName; self.title = title
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(Int.self, forKey: .id)
        unitId = c.lenient(Int.self, .unitId) ?? 0
        unitName = c.lenient(String.self, .unitName) ?? ""
        title = c.lenient(String.self, .title) ?? ""
    }
}

/// `fullAccAlsoHtml()`: the one line about `also_open`, or nil without any.
public func checkAlsoOpenText(_ links: [CheckLink]) -> String? {
    guard !links.isEmpty else { return nil }
    let names = links.map { c in
        let unit = c.unitName.isEmpty ? "another unit" : c.unitName
        return c.title.isEmpty ? unit : "\(unit) (\(c.title))"
    }
    return "Also open: \(names.joined(separator: ", ")). New marks count on \(links.count > 1 ? "all of them" : "both")."
}

/// `GET /api/checks/<id>`.
public struct CheckDetail: Codable, Sendable, Hashable {
    public var check: CheckSummary
    public var entries: [CheckEntry]
    /// The entries are only the caller's part of the check; the counts are all of it.
    public var partial: Bool
    public var report: String
    /// The other open checks that share its soldiers. The server puts a new mark
    /// on those too. Empty when there are none, or the server does not say.
    public var alsoOpen: [CheckLink]

    enum CodingKeys: String, CodingKey {
        case check, entries, partial, report
        case alsoOpen = "also_open"
    }

    public init(check: CheckSummary, entries: [CheckEntry], partial: Bool = false, report: String = "", alsoOpen: [CheckLink] = []) {
        self.check = check; self.entries = entries; self.partial = partial; self.report = report; self.alsoOpen = alsoOpen
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        check = try c.decode(CheckSummary.self, forKey: .check)
        entries = c.lenient([CheckEntry].self, .entries) ?? []
        partial = c.lenient(Bool.self, .partial) ?? false
        report = c.lenient(String.self, .report) ?? ""
        alsoOpen = c.lenient([CheckLink].self, .alsoOpen) ?? []
    }
}

/// The body of `POST /api/checks`.
public struct CheckStart: Codable, Sendable, Hashable {
    public var unitId: Int
    public var title: String

    enum CodingKeys: String, CodingKey {
        case title
        case unitId = "unit_id"
    }

    public init(unitId: Int, title: String) { self.unitId = unitId; self.title = checkTitleCut(title) }
}

/// `{check: Summary}`, the answer to a start (and the 409's body).
public struct CheckReply: Codable, Sendable, Hashable {
    public var check: CheckSummary
    public init(check: CheckSummary) { self.check = check }
}

/// One mark in `POST /api/checks/<id>/marks`. `pending` clears it, so it goes
/// without a method or a note whatever was given.
public struct CheckMark: Codable, Sendable, Hashable {
    public var personId: Int
    public var result: String
    public var method: String
    public var note: String
    /// The result the leader was looking at when they tapped. If another leader
    /// has changed it since, the server refuses the whole request (`mark_changed`).
    public var seenResult: String?
    /// Only on an undo: whose mark it takes back, and from when. The result alone
    /// does not tell this leader's mark from another's that says the same.
    public var seenMarkedBy: String?
    public var seenMarkedAt: String?

    enum CodingKeys: String, CodingKey {
        case result, method, note
        case personId = "person_id"
        case seenResult = "seen_result"
        case seenMarkedBy = "seen_marked_by"
        case seenMarkedAt = "seen_marked_at"
    }

    public init(personId: Int, result: String, method: String = "", note: String = "", seen: String? = nil) {
        self.personId = personId
        self.result = result
        seenResult = seen
        let clear = result == "pending"
        self.method = clear || !CHECK_METHODS.contains(method) ? "" : method
        self.note = clear ? "" : checkNoteCut(note)
    }

    /// Back to `before`, if the server still has the very mark in `saved`.
    public init(undoing saved: CheckEntry, to before: CheckEntry) {
        self.init(personId: before.personId, result: before.result, method: before.method, note: before.note, seen: saved.result)
        seenMarkedBy = saved.markedBy
        seenMarkedAt = saved.markedAt
    }

    /// Whether `e` is no longer what the sender was looking at (`mark_changed`).
    public func isBehind(_ e: CheckEntry) -> Bool {
        (seenResult.map { $0 != e.result } ?? false)
            || (seenMarkedBy.map { $0 != e.markedBy } ?? false)
            || (seenMarkedAt.map { $0 != e.markedAt } ?? false)
    }
}

public struct CheckMarks: Codable, Sendable, Hashable {
    public var marks: [CheckMark]
    public init(marks: [CheckMark]) { self.marks = marks }
}

/// `{check, entries, report}`: the summary, the entries that changed and the
/// report as it stands now.
public struct CheckMarksReply: Codable, Sendable, Hashable {
    public var check: CheckSummary
    public var entries: [CheckEntry]
    /// Nil from a server that does not send it.
    public var report: String?

    public init(check: CheckSummary, entries: [CheckEntry], report: String? = nil) {
        self.check = check; self.entries = entries; self.report = report
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        check = try c.decode(CheckSummary.self, forKey: .check)
        entries = c.lenient([CheckEntry].self, .entries) ?? []
        report = c.lenient(String.self, .report)
    }
}

/// The 409 `mark_changed`: another leader changed somebody first, and nothing
/// in the request was written. `entries` are the ones that changed, as they are now.
public struct CheckMarkChanged: Codable, Sendable, Hashable {
    public var entries: [CheckEntry]
    public var report: String?

    public init(entries: [CheckEntry], report: String? = nil) { self.entries = entries; self.report = report }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        entries = c.lenient([CheckEntry].self, .entries) ?? []
        report = c.lenient(String.self, .report)
    }
}

/// `POST /api/checks/<id>/close`.
public struct CheckCloseReply: Codable, Sendable, Hashable {
    public var check: CheckSummary
    public var report: String

    public init(check: CheckSummary, report: String) { self.check = check; self.report = report }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        check = try c.decode(CheckSummary.self, forKey: .check)
        report = c.lenient(String.self, .report) ?? ""
    }
}

// MARK: - What the screen shows

/// The filter chips: To do (not checked or not reached), Needs help, Accounted, All.
public enum CheckFilter: String, CaseIterable, Sendable, Hashable {
    case toDo, help, accounted, all

    public var label: String {
        switch self {
        case .toDo: return "To do"
        case .help: return "Needs help"
        case .accounted: return "Accounted"
        case .all: return "All"
        }
    }

    public func includes(_ e: CheckEntry) -> Bool {
        switch self {
        case .toDo: return e.result == "pending" || e.result == "unreached"
        case .help: return e.result == "help"
        case .accounted: return e.result == "accounted"
        case .all: return true
        }
    }

    public func count(_ entries: [CheckEntry]) -> Int { entries.filter(includes).count }
}

/// Rank, last, first, sub-unit, the note and the roster's detail (`fullAccMatches`):
/// every word has to match somewhere.
public func matchesCheckSearch(_ e: CheckEntry, _ term: String) -> Bool {
    let fields = [e.rank, e.last, e.first, e.unitName, e.note, e.detail].map { $0.lowercased() }
    return term.lowercased().split(whereSeparator: \.isWhitespace)
        .allSatisfy { word in fields.contains { $0.contains(word) } }
}

/// Soldiers of one sub-unit, as a section of the list.
public struct CheckGroup: Sendable, Hashable, Identifiable {
    public var unitId: Int
    public var unitName: String
    public var entries: [CheckEntry]
    public var id: Int { unitId }
}

/// By sub-unit in tree order (`order`, from `unitTreeOrder`; a unit it does not
/// know goes last, by name), and by rank within one.
public func checkGroups(_ entries: [CheckEntry], order: [Int: Int]) -> [CheckGroup] {
    var groups: [Int: CheckGroup] = [:]
    for e in entries {
        groups[e.unitId, default: CheckGroup(unitId: e.unitId, unitName: e.unitName, entries: [])].entries.append(e)
    }
    return groups.values
        .map { g in var g = g; g.entries = g.entries.jsSorted(rankSort); return g }
        .sorted { a, b in
            switch (order[a.unitId], order[b.unitId]) {
            case let (x?, y?): return x < y
            case (_?, nil): return true
            case (nil, _?): return false
            case (nil, nil): return jsLocaleCompare(a.unitName, b.unitName) < 0
            }
        }
}

/// "Leave · to 3JAN · Dallas": where the roster says they are. Somebody with no
/// absence whom nobody has marked today is not "Present": nobody has said so.
public func checkStatusContext(_ e: CheckEntry) -> String {
    var parts: [String] = []
    if e.status == "present" || e.status.isEmpty {
        parts.append(e.presentToday ? "Present, marked today" : "Unaccounted on today\u{2019}s roster")
    } else {
        parts.append(statusLabel(e.status))
        let sameDay = (e.status == "late" || e.status == "excused") && !e.fromDate.isEmpty && e.fromDate == e.toDate
        if !sameDay {
            if !e.toDate.isEmpty { parts.append("to \(formatDateShort(e.toDate))") }
            else if !e.fromDate.isEmpty { parts.append("since \(formatDateShort(e.fromDate))") }
        }
    }
    let detail = e.detail.jsTrimmed
    if !detail.isEmpty { parts.append(detail) }
    return parts.joined(separator: " · ")
}

/// "Phone · flat tire in Waco · jsmith 1512": how and by whom it was marked.
public func checkMarkContext(_ e: CheckEntry) -> String {
    guard e.result != "pending" || !e.note.isEmpty else { return "" }
    var parts: [String] = []
    if !e.method.isEmpty { parts.append(checkMethodLabel(e.method)) }
    if !e.note.isEmpty { parts.append(e.note) }
    if !e.markedBy.isEmpty {
        let time = e.markedAt.replacingOccurrences(of: "T", with: " ").dropFirst(11).prefix(5).replacingOccurrences(of: ":", with: "")
        parts.append(time.isEmpty ? e.markedBy : "\(e.markedBy) \(time)")
    }
    return parts.joined(separator: " · ")
}

/// Whether the server's entry is what a mark asked for: the way to tell what
/// became of one whose answer was lost.
public func checkEntryHolds(_ e: CheckEntry, _ m: CheckMark) -> Bool {
    e.personId == m.personId && e.result == m.result && e.method == m.method && e.note.jsTrimmed == m.note
}

/// "Mark accounted: N present today": marked present today and still pending.
public func checkFormationPeople(_ entries: [CheckEntry]) -> [Int] {
    entries.filter { $0.presentToday && $0.result == "pending" }.map(\.personId)
}

/// What to send once the leader has said yes to `asked`. The list may have
/// moved behind the question: another leader's answer stands, and only those
/// still pending are marked.
public func checkFormationMarks(_ entries: [CheckEntry], asked: [Int]) -> [CheckMark] {
    let asked = Set(asked)
    return entries.filter { asked.contains($0.personId) && $0.result == "pending" }
        .map { CheckMark(personId: $0.personId, result: "accounted", method: "formation", note: $0.note, seen: "pending") }
}

/// "9 marked accounted for. 2 changed by another leader were left alone."
public func checkFormationDone(marked: Int, asked: Int) -> String {
    let kept = asked - marked
    let left = kept > 0 ? " \(kept) changed by another leader \(kept == 1 ? "was" : "were") left alone." : ""
    return (marked == 0 ? "Nobody marked." : "\(marked) marked accounted for.") + left
}

/// "pltldr just changed SFC Adams to Needs help": who got there first.
public func checkChangedText(_ entries: [CheckEntry]) -> String {
    guard let e = entries.first else { return "Another leader just changed this" }
    let more = entries.count - 1
    return "\(e.markedBy.isEmpty ? "Another leader" : e.markedBy) just changed \(personLabel(e)) to \(checkResultLabel(e.result))"
        + (more > 0 ? ", and \(more) more" : "")
}

/// Marks in requests the server takes.
public func checkMarkBatches(_ marks: [CheckMark], size: Int = CHECK_MARKS_MAX) -> [[CheckMark]] {
    stride(from: 0, to: marks.count, by: size).map { Array(marks[$0..<min($0 + size, marks.count)]) }
}
