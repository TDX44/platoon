#if DEBUG
import Foundation
import PlatoonCore

// server.py's get_directory(), get_availability() and the duty roster, over the
// demo's own people and absences.
extension DemoServer {
    /// `_unit_scope()`: the unit's subtree. The demo leader may see all there is.
    private func scope(_ unit: Int?) -> Set<Int>? {
        guard let unit, units.contains(where: { $0.id == unit }) else { return nil }
        return Set(UnitTree(units).unitSubtree(unit))
    }

    // MARK: - Directory

    func directory(_ unit: Int?) -> Reply {
        guard let ids = scope(unit) else { return .error(403, "Forbidden") }
        reconcile()
        return Reply(json: people.filter { ids.contains($0.unitId) }.map { p -> [String: Any] in
            let pp = profiles[p.id] ?? [:]
            let next = events.filter { $0.personId == p.id && $0.state == "scheduled" }.min { ($0.fromDate, $0.id) < ($1.fromDate, $1.id) }
            return ["id": p.id, "rank": p.rank, "last": p.last, "first": p.first, "status": p.status, "from_date": p.fromDate,
                    "to_date": p.toDate, "notes": p.notes, "unit_id": p.unitId,
                    "dod_id": pp["dod_id"] ?? NSNull(), "dob": pp["dob"] ?? NSNull(), "mos": pp["mos"] ?? NSNull(),
                    "section": pp["section"] ?? NSNull(), "phone": pp["phone"] ?? NSNull(),
                    "next_absence": next.map { ["person_id": p.id, "status": $0.status, "from_date": $0.fromDate, "to_date": $0.toDate] as [String: Any] } ?? NSNull()]
        })
    }

    // MARK: - Availability

    func availability(_ unit: Int?, _ query: [String: String]) -> Reply {
        guard let unit, let ids = scope(unit) else { return .error(403, "Forbidden") }
        func given(_ key: String) -> String? { query[key].flatMap { $0.isEmpty ? nil : $0 } }
        let start = given("date") ?? today, end = given("to") ?? start
        guard isRealDate(start), isRealDate(end) else { return .error(400, "Dates must be YYYY-MM-DD") }
        let span = daysBetween(start, end) + 1
        if span < 1 { return .error(400, "The end of the range is before the start") }
        if span > MAX_AVAILABILITY_DAYS { return .error(400, "Ask about \(MAX_AVAILABILITY_DAYS) days or fewer") }
        let asked = (0..<span).map { addDays(start, $0) }
        var free: [[String: Any]] = [], out: [[String: Any]] = []
        for p in people where ids.contains(p.unitId) {
            let who: [String: Any] = ["id": p.id, "rank": p.rank, "last": p.last, "first": p.first]
            // The dates decide, whatever the state says, but for one ended today.
            let covering = events.filter { $0.personId == p.id && !($0.state == "completed" && $0.toDate == today) }
                .sorted { ($0.fromDate, $0.id) < ($1.fromDate, $1.id) }
                .map { e in (e, asked.filter { absenceCovers(from: e.fromDate, to: e.toDate, day: $0) }) }.filter { !$0.1.isEmpty }
            guard let newest = covering.last?.0 else { free.append(who); continue }
            let days = Set(covering.flatMap(\.1)).sorted()
            out.append(who.merging(["status": newest.status, "from_date": newest.fromDate, "to_date": newest.toDate, "notes": newest.notes,
                                    "location": newest.location, "days": days, "whole_range": days.count == span]) { $1 })
        }
        return Reply(json: ["unit": unit, "date": start, "to": end, "span": span, "available": free, "unavailable": out] as [String: Any])
    }

    // MARK: - Duty

    /// `_conflict_among()`: the newest live absence covering the day.
    private func conflict(_ personId: Int, _ day: String) -> DutyConflict? {
        events.filter { $0.personId == personId && $0.state != "completed" && absenceCovers(from: $0.fromDate, to: $0.toDate, day: day) }
            .max { ($0.fromDate, $0.id) < ($1.fromDate, $1.id) }
            .map { e in
                let from = formatDateShort(e.fromDate), to = formatDateShort(e.toDate)
                let span = to.isEmpty ? "from \(from)" : "\(from)-\(to)"
                let word = ["tdy", "ftr"].contains(e.status) ? e.status.uppercased() : e.status
                return DutyConflict(status: e.status, label: "on \(word) \(span)")
            }
    }

    func duty(_ unit: Int?, _ day: String) -> Reply {
        guard let ids = scope(unit) else { return .error(403, "Forbidden") }
        guard isRealDate(day) else { return .error(400, "date must be YYYY-MM-DD") }
        return .model(duties.filter { $0.date == day && $0.unitId.map(ids.contains) == true }
            .sorted { ($0.dutyType, $0.id) < ($1.dutyType, $1.id) }
            .map { row in
                var row = row
                row.conflict = row.personId.flatMap { conflict($0, day) }
                return row
            })
    }

    func dutyConflicts(_ unit: Int?, _ day: String) -> Reply {
        guard let ids = scope(unit) else { return .error(403, "Forbidden") }
        guard isRealDate(day) else { return .error(400, "date must be YYYY-MM-DD") }
        return .model(Dictionary(uniqueKeysWithValues: people.filter { ids.contains($0.unitId) }
            .compactMap { p in conflict(p.id, day).map { (String(p.id), $0) } }))
    }

    func addDuties(_ req: Request) -> Reply {
        guard let body = req.raw.flatMap({ try? JSONDecoder().decode(DutyBulk.self, from: $0) }) else {
            return .error(400, "Save 1 to 200 duty entries at a time.")
        }
        guard let ids = scope(body.unitId) else { return .error(404, "Not found") }
        var made: [DutyEntry] = [], skipped = 0
        for (i, e) in body.entries.enumerated() {
            guard isRealDate(e.date), !e.dutyType.isEmpty, e.dutyType.count <= 40 else {
                return .error(400, "Entry \(i + 1) needs a date (YYYY-MM-DD) and a duty.")
            }
            guard let p = person(e.personId), ids.contains(p.unitId) else { return .error(400, "Every entry needs a soldier from this unit.") }
            if duties.contains(where: { $0.date == e.date && $0.dutyType == e.dutyType && $0.personId == e.personId }) {
                skipped += 1
            } else {
                made.append(addDuty(e.date, e.dutyType, p, notes: e.notes))
            }
        }
        return .model(DutyBulkReply(created: made.count, skipped: skipped, entries: made), status: made.isEmpty ? 200 : 201)
    }

    /// A row in the table, as another leader would put it there.
    @discardableResult
    func addDuty(_ day: String, _ type: String, _ p: Person, notes: String = "") -> DutyEntry {
        let row = DutyEntry(id: (duties.map(\.id).max() ?? 700) + 1, date: day, unitId: p.unitId, dutyType: type, personId: p.id,
                            rank: p.rank, last: p.last, first: p.first, notes: notes, conflict: conflict(p.id, day))
        duties.append(row)
        return row
    }

    func deleteDuty(_ id: Int) -> Reply {
        guard duties.contains(where: { $0.id == id }) else { return .error(404, "Not found") }
        duties.removeAll { $0.id == id }
        return Reply(json: ["success": true])
    }

    func seedDuties() {
        for (offset, type, last, notes) in DemoData.duties {
            if let p = people.first(where: { $0.last == last }) { addDuty(day(offset), type, p, notes: notes) }
        }
    }
}
#endif
