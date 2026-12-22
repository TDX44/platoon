import XCTest
@testable import PlatoonCore

final class ReportHistoryTests: XCTestCase {
    func testTextKeyMatchesTheWebsite() {
        XCTAssertFalse(JSExpected.textKeys.isEmpty)
        for (text, key) in JSExpected.textKeys { XCTAssertEqual(reportTextKey(unitId: 7, text: text), key) }
        XCTAssertNotEqual(reportTextKey(unitId: 8, text: "HHC"), reportTextKey(unitId: 7, text: "HHC"))
    }

    func testTheStoredTimeIsShownAsItIs() {
        XCTAssertEqual(reportStamp("2026-12-22 06:41:09"), "22 Dec 2026, 06:41")
        XCTAssertEqual(reportStamp("2026-12-22T06:41:09"), "22 Dec 2026, 06:41")
        XCTAssertEqual(reportStamp("2026-12-22"), "22 Dec 2026")
        XCTAssertEqual(reportStamp("someday"), "someday")
        XCTAssertEqual(reportStamp(""), "")
    }

    func testDecodesTheListWhichHasNoText() throws {
        let json = #"[{"id": 3, "unit_name": "HHC", "created_at": "2026-12-22 06:41:09", "created_by": null}]"#
        let rows = try JSONDecoder().decode([SavedReport].self, from: Data(json.utf8))
        XCTAssertEqual(rows, [SavedReport(id: 3, unitName: "HHC", createdAt: "2026-12-22 06:41:09")])
    }

    func testTheLogLastsOneDutyDay() throws {
        var log = ReportSavedLog().on("2026-12-22")
        log.set("a", .saved)
        log.set("b", .unsure)
        log = try JSONDecoder().decode(ReportSavedLog.self, from: JSONEncoder().encode(log))
        XCTAssertEqual([log.entry("a"), log.entry("b"), log.entry("c")], [.saved, .unsure, nil])
        log.set("b", .saved)
        XCTAssertEqual(log.entry("b"), .saved)
        log.set("a", nil)
        XCTAssertNil(log.entry("a"))
        XCTAssertEqual(log.on("2026-12-22"), log)
        XCTAssertNil(log.on("2026-12-23").entry("b"))
    }
}
