#if DEBUG
import Foundation
import PlatoonCore

// server.py's /api/reports: get_reports(), add_report(), get_report(). The demo
// leader may see every unit there is, so only an unknown one is forbidden.
extension DemoServer {
    /// `REPORT_HISTORY_MAX`.
    private static let maxReports = 200

    /// `app_stamp()`: now, on the organization's clock.
    private var stamp: String {
        let f = DateFormatter()
        f.locale = Locale(identifier: "en_US_POSIX")
        f.timeZone = TimeZone(identifier: Self.timezone)
        f.dateFormat = "yyyy-MM-dd HH:mm:ss"
        return f.string(from: clock())
    }

    /// Newest first, and without the texts.
    func listReports(_ unit: Int?) -> Reply {
        guard let unit, units.contains(where: { $0.id == unit }) else { return .error(403, "Forbidden") }
        let ids = Set(UnitTree(units).unitSubtree(unit))
        return Reply(json: reports.filter { $0.unitId.map(ids.contains) == true }
            .sorted { $0.id > $1.id }.prefix(Self.maxReports)
            .map { ["id": $0.id, "unit_name": $0.unitName, "created_at": $0.createdAt, "created_by": $0.createdBy] as [String: Any] })
    }

    func addReport(_ body: [String: String]) -> Reply {
        guard let unit = body["unit_id"].flatMap(Int.init), units.contains(where: { $0.id == unit }) else { return .error(403, "Forbidden") }
        let text = (body["text"] ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        guard !text.isEmpty else { return .error(400, "Report text is required.") }
        let row = SavedReport(id: (reports.map(\.id).max() ?? 500) + 1, unitId: unit,
                              unitName: (body["unit_name"] ?? "").trimmingCharacters(in: .whitespacesAndNewlines),
                              text: text, createdAt: stamp, createdBy: "demo")
        reports.append(row)
        // `_prune_report_history()`: the newest of each unit.
        let own = reports.filter { $0.unitId == unit }
        if own.count > Self.maxReports { reports.removeAll { $0.id == own[0].id } }
        return .model(row, status: 201)
    }

    /// Two mornings ago and yesterday, as the website would have saved them.
    func seedReports() {
        let tree = UnitTree(units)
        for (id, days, unit, time) in [(501, -2, 1, "06:38:12"), (502, -1, 5, "06:29:40"), (503, -1, 1, "06:44:05")] {
            let day = day(days)
            let ids = Set(tree.unitSubtree(unit))
            var then = people.filter { ids.contains($0.unitId) }
            for i in then.indices where then[i].status == "present" || then[i].fromDate > day {
                then[i].status = "present"; then[i].presentDate = day
            }
            let name = tree.unitById(unit)?.name ?? ""
            let context = ReportContext(tree: tree, unitId: unit, unitName: name, today: day)
            reports.append(SavedReport(id: id, unitId: unit, unitName: name,
                                       text: buildReport(then, options: ReportOptions(), context: context),
                                       createdAt: "\(day) \(time)", createdBy: unit == 5 ? "drew.pemberton" : "demo"))
        }
    }
}
#endif
