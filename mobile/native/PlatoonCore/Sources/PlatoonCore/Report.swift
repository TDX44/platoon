import Foundation

// The accountability report text: `buildReport()` and its helpers from
// index.html, line for line. Spec: tests/test_report_js.py.

public enum ReportFormat: String, Sendable, Hashable, Codable {
    case detailed
    case strength
}

/// The viewer's report options (the web client keeps them in localStorage
/// under `reportOptions`).
public struct ReportOptions: Sendable, Hashable, Codable {
    public var format: ReportFormat
    /// Leave and Pass get a line each instead of "Leave & Pass".
    public var splitLeavePass: Bool
    public init(format: ReportFormat = .detailed, splitLeavePass: Bool = false) {
        self.format = format; self.splitLeavePass = splitLeavePass
    }
}

/// One direct child of the viewed unit, with its whole subtree's ids.
public struct ReportGroup: Sendable, Hashable {
    public var name: String
    public var ids: [Int]
    public init(name: String, ids: [Int]) { self.name = name; self.ids = ids }
}

/// `ctx`: header lines, the duty day, and the BY UNIT groups (empty for a leaf).
public struct ReportContext: Sendable, Hashable {
    public var unitName: String
    /// e.g. "17 Mar 2026" (`reportDateLabel(day:)`).
    public var dateLabel: String
    /// The duty day, YYYY-MM-DD.
    public var today: String
    public var groups: [ReportGroup]

    public init(unitName: String, dateLabel: String, today: String, groups: [ReportGroup] = []) {
        self.unitName = unitName; self.dateLabel = dateLabel; self.today = today; self.groups = groups
    }

    /// `reportContext()`: the viewed unit's direct children in tree order,
    /// each with its subtree, and the date label for `today`.
    public init(tree: UnitTree, unitId: Int, unitName: String, today: String) {
        self.init(unitName: unitName, dateLabel: reportDateLabel(day: today), today: today,
                  groups: tree.unitChildren(unitId).map { ReportGroup(name: $0.name, ids: tree.unitSubtree($0.id)) })
    }
}

private let MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
private let MONTHS_UPPER = ["JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"]

/// The (year, month 1-12, day) a YYYY-MM-DD names after JS `Date`'s rollover
/// ("2026-02-30" is 2 March), or nil where `new Date(s + 'T00:00:00')` is
/// Invalid Date (wrong shape, month outside 1-12, day outside 1-31).
private func jsDateParts(_ s: String) -> (Int, Int, Int)? {
    guard isYMDShape(s) else { return nil }
    let y = Int(s.prefix(4))!, m = Int(s.dropFirst(5).prefix(2))!, d = Int(s.suffix(2))!
    guard (1...12).contains(m), (1...31).contains(d) else { return nil }
    let dim = [31, isLeap(y) ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m - 1]
    if d <= dim { return (y, m, d) }
    return m == 12 ? (y + 1, 1, d - dim) : (y, m + 1, d - dim)
}

private func isLeap(_ y: Int) -> Bool { (y % 4 == 0 && y % 100 != 0) || y % 400 == 0 }

/// `formatDateShort(dateStr)`: "2026-03-01" -> "1MAR"; "" -> "". A string JS
/// cannot parse gives "NaNundefined", exactly as the web report would print.
public func formatDateShort(_ dateStr: String) -> String {
    if dateStr.isEmpty { return "" }
    guard let (_, m, d) = jsDateParts(dateStr) else { return "NaNundefined" }
    return "\(d)\(MONTHS_UPPER[m - 1])"
}

/// `formatDateWithYear(dateStr)`: "14MAR2026", where the year carries meaning.
/// Text that is no date comes back as it is, so it can be shown.
public func formatDateWithYear(_ dateStr: String) -> String {
    guard isRealDate(dateStr) else { return dateStr }
    return formatDateShort(dateStr) + dateStr.prefix(4)
}

/// `formatDate(new Date())` for a duty day: "2026-03-17" -> "17 Mar 2026".
public func reportDateLabel(day: String) -> String {
    guard let (y, m, d) = jsDateParts(day) else { return "" }
    return "\(d) \(MONTHS[m - 1]) \(y)"
}

/// `reportName(p)`: rank padded to 5, then "Last, First".
public func reportName(_ p: Person) -> String {
    "\(p.rank.jsPadEnd(5)) \(lastFirst(p))"
}

/// `reportCategories(splitLeavePass)`: (key, label); "leave+pass" sums both.
func reportCategories(_ splitLeavePass: Bool) -> [(String, String)] {
    [("tdy", "TDY")]
        + (splitLeavePass ? [("leave", "Leave"), ("pass", "Pass")] : [("leave+pass", "Leave & Pass")])
        + [("late", "Late"), ("excused", "Excused"), ("other", "Other"), ("ftr", "FTR")]
}

/// `REPORT_AWAY`: any other status is counted and listed as Other.
public let REPORT_AWAY: [String] = ["tdy", "leave", "pass", "late", "excused", "other", "ftr"]

/// `reportBucket(p, today, strength)`.
public func reportBucket(_ p: Person, today: String, strength: Bool = false) -> String {
    if p.status == "present" {
        if p.presentDate != today { return "unaccounted" }
        return strength && p.noFormation ? "noform" : "pdy"
    }
    return REPORT_AWAY.contains(p.status) ? p.status : "other"
}

/// `reportCounts(people, today, strength)`: "assigned" plus one count per bucket.
func reportCounts(_ people: [Person], today: String, strength: Bool = false) -> [String: Int] {
    var c: [String: Int] = ["assigned": people.count, "pdy": 0, "noform": 0, "unaccounted": 0]
    for k in REPORT_AWAY { c[k] = 0 }
    for p in people { c[reportBucket(p, today: today, strength: strength), default: 0] += 1 }
    return c
}

/// `reportCountsLine(c, splitLeavePass)`.
func reportCountsLine(_ c: [String: Int], _ splitLeavePass: Bool) -> String {
    let n: (String) -> Int = { key in key.split(separator: "+").reduce(0) { $0 + (c[String($1)] ?? 0) } }
    var parts = ["\(c["assigned"] ?? 0) Assigned", "\(c["pdy"] ?? 0) PDY"]
    if let nf = c["noform"], nf != 0 { parts.append("\(nf) Not in formation") }
    for (key, label) in reportCategories(splitLeavePass) where n(key) != 0 { parts.append("\(n(key)) \(label)") }
    if let u = c["unaccounted"], u != 0 { parts.append("\(u) Unaccounted") }
    return parts.joined(separator: ", ")
}

/// `reportBreakdown(people, ctx, splitLeavePass, strength)`: a line per group
/// with members, HQ for anyone no group claims, then TOTAL. [] for a leaf.
func reportBreakdown(_ people: [Person], _ ctx: ReportContext, _ splitLeavePass: Bool,
                     strength: Bool = false) -> [String] {
    if ctx.groups.isEmpty { return [] }
    var claimed = Set<Int>()          // indexes into people (JS keys a Set on the objects)
    var lines: [String] = []
    for g in ctx.groups {
        let ids = Set(g.ids)
        let members = people.indices.filter { ids.contains(people[$0].unitId) }
        claimed.formUnion(members)
        if !members.isEmpty {
            let line = reportCountsLine(reportCounts(members.map { people[$0] }, today: ctx.today, strength: strength),
                                        splitLeavePass)
            lines.append("\(g.name): \(line)")
        }
    }
    let hq = people.indices.filter { !claimed.contains($0) }.map { people[$0] }
    if !hq.isEmpty {
        lines.append("HQ: \(reportCountsLine(reportCounts(hq, today: ctx.today, strength: strength), splitLeavePass))")
    }
    lines.append("TOTAL: \(reportCountsLine(reportCounts(people, today: ctx.today, strength: strength), splitLeavePass))")
    return lines
}

/// `reportDateRange(p)`: "1MAR-30MAR", or "" with no dates.
func reportDateRange(_ p: Person) -> String {
    if p.fromDate.isEmpty && p.toDate.isEmpty { return "" }
    return "\(formatDateShort(p.fromDate))-\(formatDateShort(p.toDate))"
}

/// `reportDetailLine(p, bucket)`.
func reportDetailLine(_ p: Person, _ bucket: String) -> String {
    var parts: [String] = []
    if bucket == "tdy" && !p.notes.isEmpty {
        if let r = p.notes.range(of: " - ") {      // school | location
            parts.append(String(p.notes[..<r.lowerBound]))
            parts.append(String(p.notes[r.upperBound...]))
        } else {
            parts.append(p.notes)
        }
    }
    if bucket == "late" || bucket == "excused" {
        let reason = p.notes.jsTrimmed
        if !reason.isEmpty { parts.append(reason) }
        return reportName(p) + (parts.isEmpty ? "" : "  " + parts.joined(separator: " | "))
    }
    if bucket == "other" { parts.append(p.notes.isEmpty ? "Other" : "Other: \(p.notes)") }
    if bucket != "pdy" && bucket != "unaccounted" {
        let dr = reportDateRange(p)
        if !dr.isEmpty { parts.append(dr) }
    }
    return reportName(p) + (parts.isEmpty ? "" : "  " + parts.joined(separator: " | "))
}

/// `buildReport(people, opts, ctx)`: the whole text of either format.
/// `people` is the roster of the viewed unit's whole subtree. Nobody is left
/// out: anyone unaccounted is counted and, in Detailed, listed.
public func buildReport(_ people: [Person], options opts: ReportOptions, context ctx: ReportContext) -> String {
    let split = opts.splitLeavePass
    var lines = [ctx.unitName, ctx.dateLabel]
    if opts.format == .strength {
        let breakdown = reportBreakdown(people, ctx, split, strength: true)
        lines.append("")
        if !breakdown.isEmpty { lines.append(contentsOf: breakdown) }
        else { lines.append(reportCountsLine(reportCounts(people, today: ctx.today, strength: true), split)) }
        return lines.joined(separator: "\n")
    }

    lines.append("\(people.count) Assigned")
    let breakdown = reportBreakdown(people, ctx, split)
    if !breakdown.isEmpty { lines.append(contentsOf: ["", "BY UNIT"] + breakdown) }

    let inBucket: ([String]) -> [Person] = { keys in
        people.filter { keys.contains(reportBucket($0, today: ctx.today)) }
    }
    let present = inBucket(["pdy"]).jsSorted(rankSort)
    lines.append(contentsOf: ["", "PDY \(present.count)"])
    lines.append(contentsOf: present.map(reportName))

    typealias Sorter = (Person, Person) -> Int
    let sections: [(String, [String], Sorter)] =
        (split ? [("Leave", ["leave"], endDateSort), ("Pass", ["pass"], endDateSort)]
               : [("Leave & Pass", ["leave", "pass"], endDateSort)])
        + [("TDY", ["tdy"], endDateSort),
           ("LATE", ["late"], rankSort),
           ("EXCUSED", ["excused"], rankSort),
           ("OTHER", ["other"], endDateSort),
           ("FTR", ["ftr"], endDateSort),
           ("UNACCOUNTED", ["unaccounted"], rankSort)]
    for (heading, keys, sorter) in sections {
        let list = inBucket(keys).jsSorted(sorter)
        if list.isEmpty { continue }
        lines.append(contentsOf: ["", "\(heading) \(list.count)"])
        lines.append(contentsOf: list.map { reportDetailLine($0, reportBucket($0, today: ctx.today)) })
    }
    return lines.joined(separator: "\n")
}
