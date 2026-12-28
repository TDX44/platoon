#if DEBUG
import Foundation
import PlatoonCore

/// An `accountability_checks` row with its `accountability_entries`.
struct DemoCheck {
    var id: Int
    var unitId: Int
    var title: String
    var startedBy: String
    var startedAt: String
    var closedBy = ""
    var closedAt = ""
    var entries: [CheckEntry] = []
    var isOpen: Bool { closedAt.isEmpty }
}

// Full accountability, as the spec has server.py do it
// (docs/superpowers/specs/2026-12-27-full-accountability-design.md). The demo
// leader is the owner at the top, so every check is theirs to see in full.
// The report is a stand-in for `full_accountability.report_text()`.
extension DemoServer {
    private func check(_ id: Int) -> Int? { checks.firstIndex { $0.id == id } }

    /// A unit and everything above it, nearest first.
    private func lineage(_ unit: Int) -> [Int] {
        var out = [unit]
        while let parent = units.first(where: { $0.id == out.last })?.parentId { out.append(parent) }
        return out
    }

    /// The open checks on a unit, above it (nearest first) and below it.
    private func openChecks(around unit: Int) -> [(check: DemoCheck, scope: String)] {
        let up = lineage(unit)
        let below = UnitTree(units).unitSubtree(unit).dropFirst()
        return (up + below).flatMap { u in
            checks.filter { $0.isOpen && $0.unitId == u }.map { ($0, u == unit ? "own" : up.contains(u) ? "above" : "below") }
        }
    }

    /// The other open checks that somebody on this one is on as well.
    private func sharing(_ c: DemoCheck) -> [Int] {
        guard checksPerUnit, c.isOpen else { return [] }
        let ids = Set(c.entries.map(\.personId))
        return checks.indices.filter { checks[$0].isOpen && checks[$0].id != c.id && checks[$0].entries.contains { ids.contains($0.personId) } }
    }

    private func stamp(_ offsetDays: Int = 0, at time: String? = nil) -> String {
        let f = DateFormatter()
        f.locale = Locale(identifier: "en_US_POSIX")
        f.timeZone = TimeZone(identifier: Self.timezone)
        f.dateFormat = "HH:mm:ss"
        return "\(day(offsetDays)) \(time ?? f.string(from: clock()))"
    }

    func summary(_ c: DemoCheck) -> CheckSummary {
        CheckSummary(id: c.id, unitId: c.unitId, unitName: units.first { $0.id == c.unitId }?.name ?? "",
                     title: c.title, startedBy: c.startedBy, startedAt: c.startedAt, closedBy: c.closedBy,
                     closedAt: c.closedAt, open: c.isOpen, counts: CheckCounts(c.entries), canClose: true, canDelete: true)
    }

    /// The roster sync every read of an open check runs first.
    private func sync(_ i: Int) {
        guard checks[i].isOpen else { return }
        reconcile()
        let ids = Set(UnitTree(units).unitSubtree(checks[i].unitId))
        let here = people.filter { ids.contains($0.unitId) }
        checks[i].entries.removeAll { e in e.result == "pending" && !here.contains { $0.id == e.personId } }
        for p in here {
            var e = checks[i].entries.first { $0.personId == p.id } ?? CheckEntry(personId: p.id, unitId: p.unitId)
            e.unitId = p.unitId; e.unitName = units.first { $0.id == p.unitId }?.name ?? ""
            e.rank = p.rank; e.last = p.last; e.first = p.first
            e.status = p.status; e.fromDate = p.fromDate; e.toDate = p.toDate; e.detail = p.notes
            e.presentToday = isPresentToday(p, today: today)
            if let j = checks[i].entries.firstIndex(where: { $0.personId == p.id }) { checks[i].entries[j] = e } else { checks[i].entries.append(e) }
        }
    }

    // MARK: - Routes

    func listChecks(_ unit: Int?) -> Reply {
        guard let unit, units.contains(where: { $0.id == unit }) else { return .error(403, "Forbidden") }
        let near = Set(lineage(unit) + UnitTree(units).unitSubtree(unit))
        let mine = checks.filter { near.contains($0.unitId) }
        let open = openChecks(around: unit).map { c, scope in
            var s = summary(c)
            if checksPerUnit { s.scope = scope }
            return s
        }
        return .model(CheckList(open: open, history: mine.filter { !$0.isOpen }.sorted { $0.closedAt > $1.closedAt }.prefix(30).map(summary)))
    }

    func startCheck(_ req: Request) -> Reply {
        guard let body = req.raw.flatMap({ try? JSONDecoder().decode(CheckStart.self, from: $0) }) else {
            return .error(400, "unit_id is required")
        }
        guard units.contains(where: { $0.id == body.unitId }) else { return .error(404, "Not found") }
        if let open = openChecks(around: body.unitId).first(where: { !checksPerUnit || $0.scope == "own" })?.check {
            return Reply(status: 409, data: (try? JSONEncoder().encode(OpenConflict(check: summary(open)))) ?? Data(), type: "application/json")
        }
        let id = (checks.map(\.id).max() ?? 300) + 1
        checks.append(DemoCheck(id: id, unitId: body.unitId, title: checkTitleCut(body.title), startedBy: "demo", startedAt: stamp()))
        sync(checks.count - 1)
        return .model(CheckReply(check: summary(checks[checks.count - 1])), status: 201)
    }

    private struct OpenConflict: Encodable {
        let error = "check_open"
        let check: CheckSummary
    }

    func getCheck(_ id: Int) -> Reply {
        guard let i = check(id) else { return .error(404, "Not found") }
        sync(i)
        let c = checks[i]
        var entries = c.entries
        if !c.isOpen { for j in entries.indices { entries[j].presentToday = false } }
        let also = sharing(c).map { checks[$0] }.map { other in
            CheckLink(id: other.id, unitId: other.unitId, unitName: summary(other).unitName, title: other.title)
        }
        return .model(CheckDetail(check: summary(c), entries: entries, partial: false, report: report(c), alsoOpen: also))
    }

    func markCheck(_ id: Int, _ req: Request) -> Reply {
        guard let i = check(id) else { return .error(404, "Not found") }
        guard checks[i].isOpen else { return Reply(status: 409, json: ["error": "check_closed", "message": "This check is closed."]) }
        guard let body = req.raw.flatMap({ try? JSONDecoder().decode(CheckMarks.self, from: $0) }),
              (1...CHECK_MARKS_MAX).contains(body.marks.count) else {
            return .error(400, "Send 1 to \(CHECK_MARKS_MAX) marks.")
        }
        sync(i)
        for m in body.marks {
            guard checks[i].entries.contains(where: { $0.personId == m.personId }) else { return .error(400, "Unknown person \(m.personId)") }
            guard CHECK_RESULTS.contains(m.result) else { return .error(400, "Invalid result") }
            guard m.method.isEmpty || CHECK_METHODS.contains(m.method) else { return .error(400, "Invalid method") }
            guard m.note.unicodeScalars.count <= CHECK_NOTE_MAX_LEN else { return .error(400, "The note is longer than \(CHECK_NOTE_MAX_LEN) characters.") }
        }
        let moved = checks[i].entries.filter { e in body.marks.contains { $0.personId == e.personId && $0.seenResult != nil && $0.seenResult != e.result } }
        if !moved.isEmpty {
            return Reply(status: 409, data: (try? JSONEncoder().encode(MarkChanged(report: report(checks[i]), entries: moved))) ?? Data(),
                         type: "application/json")
        }
        let others = sharing(checks[i])
        var changed: [CheckEntry] = []
        for m in body.marks {
            let j = checks[i].entries.firstIndex { $0.personId == m.personId }!
            let clear = m.result == "pending", was = checks[i].entries[j]
            checks[i].entries[j].result = m.result
            checks[i].entries[j].method = clear ? "" : m.method
            checks[i].entries[j].note = clear ? "" : m.note.trimmingCharacters(in: .whitespacesAndNewlines)
            checks[i].entries[j].markedBy = clear ? "" : "demo"
            checks[i].entries[j].markedAt = clear ? "" : stamp()
            changed.append(checks[i].entries[j])
            for o in others {
                guard let k = checks[o].entries.firstIndex(where: { $0.personId == m.personId }) else { continue }
                guard Self.carries(was, checks[o].entries[k], m.result) else { continue }
                let now = checks[i].entries[j]
                checks[o].entries[k].result = now.result; checks[o].entries[k].method = now.method; checks[o].entries[k].note = now.note
                checks[o].entries[k].markedBy = now.markedBy; checks[o].entries[k].markedAt = now.markedAt
            }
        }
        return .model(CheckMarksReply(check: summary(checks[i]), entries: changed, report: report(checks[i])))
    }

    /// `full_accountability.carries()`.
    static func carries(_ before: CheckEntry, _ other: CheckEntry, _ result: String) -> Bool {
        func mark(_ e: CheckEntry) -> [String] { [e.result, e.method, e.note, e.markedBy, e.markedAt] }
        if mark(before) == mark(other) { return true }
        return ["pending": ["accounted", "help", "unreached"], "unreached": ["accounted", "help"], "accounted": ["help"]][other.result]?
            .contains(result) == true
    }

    private struct MarkChanged: Encodable {
        let error = "mark_changed"
        let message = "Another leader has changed this since."
        let report: String
        let entries: [CheckEntry]
    }

    /// Another leader marks somebody on an open check behind the app's back.
    func markElsewhere(_ personId: Int, _ result: String, note: String = "", on id: Int? = nil) {
        guard let i = checks.firstIndex(where: { $0.isOpen && (id == nil || $0.id == id) }),
              let j = checks[i].entries.firstIndex(where: { $0.personId == personId }) else { return }
        checks[i].entries[j].result = result
        checks[i].entries[j].method = "phone"
        checks[i].entries[j].note = note
        checks[i].entries[j].markedBy = "pltldr"
        checks[i].entries[j].markedAt = stamp()
    }

    func closeCheck(_ id: Int) -> Reply {
        guard let i = check(id) else { return .error(404, "Not found") }
        guard checks[i].isOpen else { return Reply(status: 409, json: ["error": "check_closed", "message": "This check is already closed."]) }
        sync(i)
        checks[i].closedBy = "demo"
        checks[i].closedAt = stamp()
        return .model(CheckCloseReply(check: summary(checks[i]), report: report(checks[i])))
    }

    func deleteCheck(_ id: Int) -> Reply {
        guard check(id) != nil else { return .error(404, "Not found") }
        checks.removeAll { $0.id == id }
        return Reply(json: ["success": true])
    }

    // MARK: - The report (a stand-in for the server's)

    private func when(_ stamp: String) -> String {
        let day = reportDateLabel(day: String(stamp.prefix(10)))
        return "\(day) \(stamp.dropFirst(11).prefix(5).replacingOccurrences(of: ":", with: ""))"
    }

    private func pad(_ s: String, _ n: Int) -> String { s.count >= n ? s : s + String(repeating: " ", count: n - s.count) }

    func report(_ c: DemoCheck) -> String {
        let n = CheckCounts(c.entries)
        let unit = units.first { $0.id == c.unitId }?.name ?? ""
        var lines = ["FULL ACCOUNTABILITY", c.title.isEmpty ? unit : "\(unit) - \(c.title)",
                     "Started \(when(c.startedAt)) by \(c.startedBy)",
                     c.isOpen ? "In progress, \(when(stamp()))" : "Closed \(when(c.closedAt)) by \(c.closedBy)",
                     "\(n.total) Assigned | \(n.accountedFor) Accounted for | \(n.unreached) Not reached | \(n.pending) Pending"]
        if n.help > 0 { lines.append("\(n.help) need\(n.help == 1 ? "s" : "") assistance") }
        let tree = UnitTree(units)
        let kids = tree.unitChildren(c.unitId)
        if !kids.isEmpty {
            lines += ["", "BY UNIT"]
            func row(_ name: String, _ ids: Set<Int>) {
                let es = c.entries.filter { ids.contains($0.unitId) }
                if !es.isEmpty { lines.append("\(pad(name, 10)) \(es.filter(\.isDone).count)/\(es.count)") }
            }
            row("HQ", [c.unitId])
            for k in kids { row(k.name, Set(tree.unitSubtree(k.id))) }
        }
        func section(_ title: String, _ result: String) {
            let es = c.entries.filter { $0.result == result }.jsSorted(rankSort)
            lines += ["", "\(title) \(es.count)"]
            for e in es {
                let status = e.status == "present" ? (e.presentToday ? "Present" : "") : checkStatusContext(e).replacingOccurrences(of: " · ", with: " ")
                let parts = [e.unitName, status,
                             e.method.isEmpty ? "" : checkMethodLabel(e.method), e.note].filter { !$0.isEmpty }
                lines.append("\(pad(e.rank, 5)) \(lastFirst(e))  \(parts.joined(separator: " | "))")
            }
        }
        section("NEEDS ASSISTANCE", "help")
        section("NOT REACHED", "unreached")
        section("PENDING", "pending")
        section("ACCOUNTED", "accounted")
        return lines.joined(separator: "\n")
    }

    // MARK: - Seeds

    /// One closed check in the history.
    func seedChecks() {
        var c = DemoCheck(id: 301, unitId: 1, title: "Severe weather", startedBy: "demo", startedAt: stamp(-12, at: "19:05:00"))
        checks = [c]
        sync(0)
        c = checks[0]
        for j in c.entries.indices {
            c.entries[j].presentToday = false
            c.entries[j].result = "accounted"
            c.entries[j].method = j % 3 == 0 ? "in_person" : "phone"
            c.entries[j].markedBy = "demo"
            c.entries[j].markedAt = stamp(-12, at: "19:\(String(format: "%02d", 10 + j)):00")
        }
        if let j = c.entries.firstIndex(where: { $0.last == "Juniper" }) {
            c.entries[j].result = "help"; c.entries[j].note = "Power out at home; picked up by SSG Eastvale"
        }
        c.closedBy = "demo"
        c.closedAt = stamp(-12, at: "20:40:00")
        checks[0] = c
    }

    /// `-demo-squad-check`: one under way on 1st Squad, nobody marked yet.
    func seedSquadCheck() {
        checks.append(DemoCheck(id: 303, unitId: 3, title: "Barracks fire alarm", startedBy: "demo", startedAt: stamp(at: "08:30:00")))
        sync(checks.count - 1)
    }

    /// `-demo-check`: one under way on the company, part marked.
    func seedOpenCheck() {
        checks.append(DemoCheck(id: 302, unitId: 1, title: "Holiday block leave", startedBy: "demo", startedAt: stamp(at: "08:00:00")))
        let i = checks.count - 1
        sync(i)
        let marks: [(String, String, String, String)] = [
            ("Alderwick", "accounted", "in_person", ""), ("Calloway", "accounted", "in_person", ""),
            ("Dunmore", "accounted", "phone", "With family in Sampleton"), ("Eastvale", "accounted", "text", ""),
            ("Thornbury", "help", "phone", "Car broke down outside Fort Sample, needs a ride back"),
            ("Vantage", "unreached", "", "Called 0815 and 0840, no answer"), ("Larkspur", "accounted", "phone", ""),
            ("Westbrook", "accounted", "in_person", ""),
        ]
        for (last, result, method, note) in marks {
            guard let j = checks[i].entries.firstIndex(where: { $0.last == last }) else { continue }
            checks[i].entries[j].result = result; checks[i].entries[j].method = method; checks[i].entries[j].note = note
            checks[i].entries[j].markedBy = "demo"; checks[i].entries[j].markedAt = stamp(at: "08:20:00")
        }
    }
}
#endif
