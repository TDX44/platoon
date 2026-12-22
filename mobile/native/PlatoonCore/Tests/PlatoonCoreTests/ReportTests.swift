import XCTest
@testable import PlatoonCore

/// Port of tests/test_report_js.py: its assertions, plus the whole text of
/// every case compared with what buildReport() printed under node (JSExpected).
final class ReportTests: XCTestCase {
    let today = "2026-03-17"
    let detailed = ReportOptions(format: .detailed, splitLeavePass: false)
    let strength = ReportOptions(format: .strength, splitLeavePass: false)
    // Company 1 with 1st PLT (2) and 2nd PLT (3, which has squad 4).
    let groups = [ReportGroup(name: "1st PLT", ids: [2]), ReportGroup(name: "2nd PLT", ids: [3, 4])]

    func ctx(_ groups: [ReportGroup] = []) -> ReportContext {
        ReportContext(unitName: "HHC", dateLabel: "17 Mar 2026", today: today, groups: groups)
    }

    func soldier(_ id: Int, _ rank: String, _ last: String, status: String = "present", unit: Int = 2,
                 present: Bool = true, noFormation: Bool = false) -> Person {
        Person(id: id, rank: rank, last: last, first: "A", unitId: unit, status: status,
               presentDate: status == "present" && present ? today : "", noFormation: noFormation)
    }

    func report(_ people: [Person], _ opts: ReportOptions, _ groups: [ReportGroup] = []) -> String {
        buildReport(people, options: opts, context: ctx(groups))
    }

    func testFlatDetailed() {
        let flat = report(JSExpected.roster, detailed)
        XCTAssertEqual(flat, JSExpected.report["flat"])
        let lines = flat.components(separatedBy: "\n")
        XCTAssertEqual(Array(lines[0..<3]), ["HHC", "17 Mar 2026", "9 Assigned"])
        let pdy = lines.firstIndex(of: "PDY 3")!
        XCTAssertEqual(lines[(pdy + 1)...(pdy + 3)].map { String($0.split(separator: " ")[0]) }, ["1SG", "SFC", "SGT"])
        let un = lines.firstIndex(of: "UNACCOUNTED 1")!
        XCTAssertTrue(lines[un...].contains { $0.contains("Gray") })
        XCTAssertTrue(lines.contains("Leave & Pass 2") && lines.contains("TDY 1") && lines.contains("FTR 1"))
        XCTAssertTrue(lines.contains { $0.contains("Air Assault | Fort Example | 1MAR-30MAR") })
        let late = lines.first { $0.contains("Fox") }!
        XCTAssertTrue(late.hasSuffix("Traffic") && !late.contains("MAR"), late)
        XCTAssertFalse(flat.contains("BY UNIT"), "a leaf unit got a breakdown")
    }

    func testTreeDetailed() {
        let text = report(JSExpected.roster, detailed, groups)
        XCTAssertEqual(text, JSExpected.report["tree"])
        let tree = text.components(separatedBy: "\n")
        let i = tree.firstIndex(of: "BY UNIT")!
        XCTAssertEqual(tree[i + 1], "1st PLT: 4 Assigned, 1 PDY, 1 Leave & Pass, 1 Late, 1 FTR")
        XCTAssertEqual(tree[i + 2], "2nd PLT: 4 Assigned, 1 PDY, 1 TDY, 1 Leave & Pass, 1 Unaccounted")
        XCTAssertEqual(tree[i + 3], "HQ: 1 Assigned, 1 PDY")
        XCTAssertTrue(tree[i + 4].hasPrefix("TOTAL: 9 Assigned, 3 PDY"))
        XCTAssertTrue(tree[i + 4].hasSuffix("1 Unaccounted"))
    }

    func testSplitLeavePass() {
        let split = report(JSExpected.roster, ReportOptions(format: .detailed, splitLeavePass: true))
        XCTAssertEqual(split, JSExpected.report["split"])
        let lines = split.components(separatedBy: "\n")
        XCTAssertTrue(lines.contains("Leave 1") && lines.contains("Pass 1") && !lines.contains("Leave & Pass 2"))
        XCTAssertEqual(report(JSExpected.roster, ReportOptions(format: .detailed, splitLeavePass: true), groups),
                       JSExpected.report["splitTree"])
    }

    func testStrength() {
        let flat = report(JSExpected.roster, strength)
        XCTAssertEqual(flat, JSExpected.report["strengthFlat"])
        XCTAssertEqual(flat.components(separatedBy: "\n"), [
            "HHC", "17 Mar 2026", "",
            "9 Assigned, 3 PDY, 1 TDY, 2 Leave & Pass, 1 Late, 1 FTR, 1 Unaccounted"])
        let st = report(JSExpected.roster, strength, groups)
        XCTAssertEqual(st, JSExpected.report["strengthTree"])
        let lines = st.components(separatedBy: "\n")
        XCTAssertTrue(lines[3].hasPrefix("1st PLT: "))
        XCTAssertEqual(lines[5], "HQ: 1 Assigned, 1 PDY")
        XCTAssertTrue(lines[6].hasPrefix("TOTAL: 9"))
    }

    // PDY names are always listed, however big the unit.
    func testBigUnitStillListsPDY() {
        let big = (0..<20).map { soldier(100 + $0, "SPC", String(format: "Z%02d", $0)) }
        let text = report(big, detailed)
        XCTAssertEqual(text, JSExpected.big)
        XCTAssertTrue(text.contains("PDY 20") && text.contains("Z00") && text.contains("Z19"))
    }

    // An unknown status is counted as Other so the categories still add up.
    func testUnknownStatusIsOther() {
        let text = report([soldier(1, "SPC", "Odd", status: "quarters")], detailed)
        XCTAssertEqual(text, JSExpected.odd)
        XCTAssertTrue(text.components(separatedBy: "\n").contains("OTHER 1"))
    }

    // no_formation: PDY on Detailed, counted apart on Strength.
    func testNoFormation() {
        let nf = [soldier(1, "SFC", "Boone"), soldier(2, "SPC", "Clerk", noFormation: true),
                  soldier(3, "SPC", "Late", present: false, noFormation: true)]
        let d = report(nf, detailed), s = report(nf, strength)
        XCTAssertEqual(d, JSExpected.noFormationDetailed)
        XCTAssertEqual(s, JSExpected.noFormationStrength)
        XCTAssertTrue(d.components(separatedBy: "\n").contains("PDY 2") && !d.contains("Not in formation"))
        XCTAssertEqual(s.components(separatedBy: "\n").last, "3 Assigned, 1 PDY, 1 Not in formation, 1 Unaccounted")
    }

    // Not in the JS test: blank/unknown ranks, Other with notes, open-ended and
    // rolled-over dates, a blank late reason, accented names. Still the JS's output.
    func testEdgeCasesMatchTheJS() {
        XCTAssertEqual(report(JSExpected.edgePeople, detailed), JSExpected.edgeDetailed)
        XCTAssertEqual(report(JSExpected.edgePeople, strength), JSExpected.edgeStrength)
        XCTAssertEqual(report(JSExpected.edgePeople, ReportOptions(format: .detailed, splitLeavePass: true),
                              [ReportGroup(name: "A", ids: [2])]), JSExpected.edgeSplitGrouped)
    }

    func testFormatDateShortFollowsJSDate() {
        // new Date(s + 'T00:00:00') under node: rollover, and Invalid Date printed as-is.
        XCTAssertEqual(formatDateShort(""), "")
        XCTAssertEqual(formatDateShort("2026-03-01"), "1MAR")
        XCTAssertEqual(formatDateShort("2026-12-31"), "31DEC")
        XCTAssertEqual(formatDateShort("2024-02-29"), "29FEB")
        XCTAssertEqual(formatDateShort("2026-02-29"), "1MAR")
        XCTAssertEqual(formatDateShort("2026-02-30"), "2MAR")
        XCTAssertEqual(formatDateShort("2026-04-31"), "1MAY")
        XCTAssertEqual(formatDateShort("2026-13-01"), "NaNundefined")
        XCTAssertEqual(formatDateShort("2026-03-00"), "NaNundefined")
        XCTAssertEqual(formatDateShort("2026-03-32"), "NaNundefined")
        XCTAssertEqual(formatDateShort("2026-3-1"), "NaNundefined")
        XCTAssertEqual(formatDateShort("2026-03-01 "), "NaNundefined")
        XCTAssertEqual(reportDateLabel(day: "2026-03-17"), "17 Mar 2026")
    }

    func testContextFromTheTree() {
        let tree = UnitTree([
            OrgUnit(id: 1, name: "HHC"), OrgUnit(id: 3, parentId: 1, name: "2nd PLT"),
            OrgUnit(id: 2, parentId: 1, name: "1st PLT"), OrgUnit(id: 4, parentId: 3, name: "Squad"),
        ])
        let c = ReportContext(tree: tree, unitId: 1, unitName: "HHC", today: today)
        XCTAssertEqual(c, ctx(groups))
        XCTAssertEqual(buildReport(JSExpected.roster, options: detailed, context: c), JSExpected.report["tree"])
    }
}
