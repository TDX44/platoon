import XCTest
@testable import PlatoonCore

/// Port of tests/test_unit_tree_js.py and the logic (not the markup) of
/// tests/test_org_chart_js.py.
final class UnitTreeTests: XCTestCase {
    // tests/test_unit_tree_js.py UNITS
    let units = UnitTree([
        OrgUnit(id: 1, parentId: nil, kind: "company", name: "HHC", slug: "hhc", count: 1),
        OrgUnit(id: 2, parentId: 1, kind: "platoon", name: "2nd Platoon", slug: "2ndplatoon", count: 20),
        OrgUnit(id: 3, parentId: 2, kind: "squad", name: "Alpha", slug: "alpha", count: 4),
        OrgUnit(id: 4, parentId: 1, kind: "platoon", name: "1st Platoon", slug: "1stplatoon", count: 30),
    ])

    func testUnitTreeHelpers() {
        XCTAssertEqual(units.unitSubtree(2).sorted(), [2, 3])
        XCTAssertEqual(units.unitHeadcount(1), 55)
        XCTAssertEqual(units.unitBySlug("1stplatoon")?.id, 4)
        // Name-sorted, not id-sorted: "1st Platoon" (4) precedes "2nd Platoon" (2).
        XCTAssertEqual(units.unitChildren(1).map(\.id), [4, 2])
        XCTAssertNil(units.unitBySlug("nope"))
        XCTAssertEqual(units.unitById(3)?.name, "Alpha")
        XCTAssertNil(units.unitById(99))
        XCTAssertNil(units.unitById(nil))
        XCTAssertEqual(units.unitSubtree(1), [1, 4, 2, 3], "breadth-first, children in name order")
    }

    // tests/test_org_chart_js.py THREE_LEVEL and TODAY_TREE
    static let threeLevel: [OrgUnit] = [
        OrgUnit(id: 1, parentId: nil, kind: "company", name: "HHC", count: 1),
        OrgUnit(id: 2, parentId: 1, kind: "platoon", name: "1st Platoon", count: 2),
        OrgUnit(id: 3, parentId: 2, kind: "squad", name: "1st Squad", count: 3),
        OrgUnit(id: 4, parentId: 3, kind: "team", name: "Alpha Team", count: 4),
        OrgUnit(id: 5, parentId: 2, kind: "squad", name: "2nd Squad", count: 5),
        OrgUnit(id: 6, parentId: 1, kind: "platoon", name: "2nd Platoon", count: 6),
        OrgUnit(id: 7, parentId: 1, kind: "platoon", name: "3rd Platoon", count: 7),
    ]
    static let todayTree: [OrgUnit] = zip(threeLevel, [(1, 0), (1, 1), (2, 1), (3, 0), (4, 1), (5, 1), (7, 0)]).map {
        var u = $0.0; u.present = $0.1.0; u.unaccounted = $0.1.1; return u
    }

    func testChartShape() {
        let tree = UnitTree(Self.threeLevel)
        // One column per direct child, name-sorted.
        XCTAssertEqual(tree.unitChildren(1).map(\.name), ["1st Platoon", "2nd Platoon", "3rd Platoon"])
        // Depth-first within a column: what the chart stacks, and what formation walks.
        let order = tree.unitTreeOrder(2).sorted { $0.value < $1.value }.map { tree.unitById($0.key)!.name }
        XCTAssertEqual(order, ["1st Platoon", "1st Squad", "Alpha Team", "2nd Squad"])
        XCTAssertEqual(tree.unitChildren(6), [])
        // Headcounts roll up the subtree.
        XCTAssertEqual(tree.unitHeadcount(1), 28)
        XCTAssertEqual(tree.unitHeadcount(2), 14, "1st Platoon should count 2+3+4+5")
        XCTAssertEqual(kindLabel("platoon"), "Platoon")
        XCTAssertEqual(kindLabel(""), "")
    }

    func testCardsShowTodaysAccountability() {
        let tree = UnitTree(Self.todayTree)
        func card(_ id: Int) -> UnitCardCounts { unitCardCounts(headcount: tree.unitHeadcount(id), today: tree.unitTodayCounts(id)) }
        XCTAssertEqual(tree.unitTodayCounts(1), TodayCounts(present: 23, unaccounted: 4))
        // 28 assigned, 4 unaccounted: "24 / 28 accounted" (accounted, not present).
        XCTAssertEqual(card(1), .today(accounted: 24, total: 28, unaccounted: 4, percent: 86))
        XCTAssertEqual(card(2), .today(accounted: 11, total: 14, unaccounted: 3, percent: 79))
        // Nobody unaccounted: no badge (unaccounted == 0).
        XCTAssertEqual(card(7), .today(accounted: 7, total: 7, unaccounted: 0, percent: 100))
        // Without the server's counts the card keeps the plain headcount.
        let plain = UnitTree(Self.threeLevel)
        XCTAssertNil(plain.unitTodayCounts(1))
        XCTAssertEqual(unitCardCounts(headcount: plain.unitHeadcount(1), today: plain.unitTodayCounts(1)), .headcount(28))
        // One unit in the subtree missing its count is "no counts", not a partial sum.
        var partial = Self.todayTree
        partial[4].present = nil
        XCTAssertNil(UnitTree(partial).unitTodayCounts(1))
        XCTAssertNotNil(UnitTree(partial).unitTodayCounts(6))
        XCTAssertNil(UnitTree(partial).unitTodayCounts(99), "an unknown unit has no counts")
        // Floored at 0 and an empty unit draws no bar.
        XCTAssertEqual(unitCardCounts(headcount: 2, today: TodayCounts(present: 0, unaccounted: 5)),
                       .today(accounted: 0, total: 2, unaccounted: 5, percent: 0))
        XCTAssertEqual(unitCardCounts(headcount: 0, today: TodayCounts(present: 0, unaccounted: 0)),
                       .today(accounted: 0, total: 0, unaccounted: 0, percent: 0))
    }

    func testTheHomeStatusCard() {
        // statusBehind: 56 assigned, 37 unaccounted.
        let behind = homeStatus(headcount: 56, today: TodayCounts(present: 12, unaccounted: 37))
        XCTAssertEqual(behind, .counts(accounted: 19, total: 56, unaccounted: 37, percent: 34))
        XCTAssertEqual(behind.primaryAction, "Take accountability")
        XCTAssertTrue(behind.offersFormation)
        // statusDone
        let done = homeStatus(headcount: 28, today: TodayCounts(present: 20, unaccounted: 0))
        XCTAssertEqual(done, .counts(accounted: 28, total: 28, unaccounted: 0, percent: 100))
        XCTAssertEqual(done.primaryAction, "Open roster")
        // statusNoCounts: the headcount, never a made-up "0 accounted".
        XCTAssertEqual(homeStatus(headcount: 28, today: nil), .headcount(28))
        XCTAssertEqual(homeStatus(headcount: 28, today: nil).primaryAction, "Open roster")
        // statusEmpty: no formation entry.
        XCTAssertEqual(homeStatus(headcount: 0, today: nil), .empty)
        XCTAssertFalse(homeStatus(headcount: 0, today: nil).offersFormation)
        // The unaccounted count is clamped to 0...n.
        XCTAssertEqual(homeStatus(headcount: 3, today: TodayCounts(present: 0, unaccounted: 9)),
                       .counts(accounted: 0, total: 3, unaccounted: 3, percent: 0))
        XCTAssertEqual(homeStatus(headcount: -4, today: nil), .empty)
    }

    func testMathRoundHalvesGoUp() {
        XCTAssertEqual(jsRound(0.5), 1)
        XCTAssertEqual(jsRound(2.5), 3)
        XCTAssertEqual(jsRound(33.928), 34)
        XCTAssertEqual(jsRound(12.5), 13)
    }
}
