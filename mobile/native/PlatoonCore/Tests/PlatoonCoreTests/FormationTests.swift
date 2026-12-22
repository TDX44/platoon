import XCTest
@testable import PlatoonCore

/// Port of tests/test_formation_order.py, case for case.
final class FormationTests: XCTestCase {
    let today = "2026-03-17"

    func soldier(_ id: Int, _ rank: String = "SPC", _ last: String = "Zulu", status: String = "present",
                 presentDate: String = "", noFormation: Bool = false) -> Person {
        Person(id: id, rank: rank, last: last, first: "A", status: status, presentDate: presentDate,
               noFormation: noFormation)
    }

    func run(_ people: [Person], groups: [Int: Int]? = nil) -> (queue: [Int], known: [Int]) {
        let out = groups.map { g in formationQueue(people, today: today, groupOf: { g[$0.id]! }) }
            ?? formationQueue(people, today: today)
        return (out.queue.map(\.id), out.known.map(\.id))
    }

    // 1. Everyone unaccounted gets asked, senior first, then alphabetically.
    func testSeniorFirstThenAlphabetical() {
        let out = run([soldier(1, "SPC", "Alvarez"), soldier(2, "SFC", "Boone"),
                       soldier(3, "SGT", "Crane"), soldier(4, "SGT", "Ash")])
        XCTAssertEqual(out.queue, [2, 4, 3, 1])
        XCTAssertEqual(out.known, [])
    }

    // 2. Someone already marked present today is not asked again; yesterday's mark is stale.
    func testPresentTodayIsNotAskedAgain() {
        var out = run([soldier(1), soldier(2, presentDate: today)])
        XCTAssertEqual(out.queue, [1])
        XCTAssertEqual(out.known, [], "present-today is accounted for, not \"on the books away\"")
        out = run([soldier(1, presentDate: "2026-03-16")])
        XCTAssertEqual(out.queue, [1])
    }

    // 3. Away on a current absence: not asked, handed back as known.
    func testAwayIsKnownNotQueued() {
        let out = run([soldier(1), soldier(2, status: "tdy"), soldier(3, status: "leave")])
        XCTAssertEqual(out.queue, [1])
        XCTAssertEqual(out.known, [2, 3])
    }

    // 5. Every away status lands in known, never in the queue.
    func testEveryAwayStatusIsKnown() {
        let away = ["tdy", "leave", "pass", "other", "ftr"].enumerated().map { soldier($0.offset + 2, status: $0.element) }
        let out = run([soldier(1)] + away)
        XCTAssertEqual(out.queue, [1])
        XCTAssertEqual(out.known, [2, 3, 4, 5, 6])
    }

    // 6. A fully accounted-for platoon produces an empty queue.
    func testFullyAccountedIsEmpty() {
        XCTAssertEqual(run([soldier(1, presentDate: today), soldier(2, status: "tdy")]).queue, [])
    }

    // 6b. no_formation: neither asked nor listed, whatever their status.
    func testNoFormationIsNeitherAskedNorListed() {
        let out = run([soldier(1), soldier(2, noFormation: true), soldier(3, status: "leave", noFormation: true)])
        XCTAssertEqual(out.queue, [1])
        XCTAssertEqual(out.known, [])
    }

    // 7. An empty roster is not a crash.
    func testEmptyRoster() {
        let out = run([])
        XCTAssertEqual(out.queue, [])
        XCTAssertEqual(out.known, [])
    }

    // 7b. Sub-units in tree order (group number), senior first inside each; known stays rank order.
    func testGroupsWalkTheTreeThenRank() {
        let roster = [
            soldier(1, "SSG", "Able"),     // 2nd PLT
            soldier(2, "PVT", "Baker"),    // 1st PLT
            soldier(3, "1SG", "Cole"),     // HQ
            soldier(4, "SFC", "Dunn"),     // 1st PLT
            soldier(5, "SPC", "Eads"),     // 2nd PLT
            soldier(6, "SGT", "Fry", status: "tdy"),
        ]
        let out = run(roster, groups: [1: 2, 2: 1, 3: 0, 4: 1, 5: 2, 6: 1])
        XCTAssertEqual(out.queue, [3, 4, 2, 1, 5])
        XCTAssertEqual(out.known, [6])
    }

    // 7b, the way the app builds groupOf: unitTreeOrder() of the formation's unit.
    func testGroupOfFromUnitTreeOrder() {
        let tree = UnitTree([
            OrgUnit(id: 1, name: "HHC"), OrgUnit(id: 2, parentId: 1, name: "1st PLT"),
            OrgUnit(id: 3, parentId: 1, name: "2nd PLT"), OrgUnit(id: 4, parentId: 2, name: "A Squad"),
        ])
        let order = tree.unitTreeOrder(1)
        XCTAssertEqual(order, [1: 0, 2: 1, 4: 2, 3: 3])
        let people = [
            Person(id: 1, rank: "SPC", last: "Outside", unitId: 99),
            Person(id: 2, rank: "PVT", last: "Squad", unitId: 4),
            Person(id: 3, rank: "SPC", last: "Second", unitId: 3),
            Person(id: 4, rank: "SFC", last: "First", unitId: 2),
            Person(id: 5, rank: "1SG", last: "Hq", unitId: 1),
        ]
        let out = formationQueue(people, today: today, groupOf: formationGroupOf(order: order))
        XCTAssertEqual(out.queue.map(\.id), [5, 4, 2, 3, 1])
    }

    // 8b. Leave, Pass and TDY ask until when.
    func testMultiDayStatuses() {
        XCTAssertEqual(FORMATION_MULTI_DAY, ["leave", "pass", "tdy"])
        XCTAssertEqual(FORMATION_REASONS, ["late", "excused", "leave", "pass", "tdy", "other", "ftr"])
    }

    // 8c. formationToDate(): the same six cases.
    func testFormationToDate() {
        XCTAssertEqual(formationToDate(today: today, picked: ""), .to(today))
        XCTAssertEqual(formationToDate(today: today, picked: today), .to(today))
        XCTAssertEqual(formationToDate(today: today, picked: "2026-03-31"), .to("2026-03-31"))
        XCTAssertEqual(formationToDate(today: today, picked: "2026-03-16"), .error("The end date cannot be before today."))
        XCTAssertEqual(formationToDate(today: today, picked: "03/31/2026"), .error("Pick a date from the calendar."))
        XCTAssertEqual(formationToDate(today: today, picked: "2026-3-31"), .error("Pick a date from the calendar."))
    }

    // 9. "Everyone else present" marks only the rest of the queue that is still unaccounted.
    func testFormationRemaining() {
        let people = [soldier(1), soldier(2), soldier(3, status: "leave"), soldier(4, presentDate: today), soldier(5)]
        // Queue was [1, 2, 3, 4, 5]; the card on screen is index 1. 3 was booked away
        // during formation and 4 marked present, so neither is marked again.
        XCTAssertEqual(formationRemaining(ids: [1, 2, 3, 4, 5], index: 1, people: people, today: today).map(\.id), [2, 5])
        XCTAssertEqual(formationRemaining(ids: [1, 2], index: 2, people: people, today: today).map(\.id), [])
        XCTAssertEqual(formationRemaining(ids: [1, 42], index: 0, people: people, today: today).map(\.id), [1],
                       "an id no longer on the roster is dropped")
    }

    func testUnaccountedAndSameDay() {
        XCTAssertTrue(isUnaccounted(soldier(1), today: today))
        XCTAssertFalse(isUnaccounted(soldier(1, presentDate: today), today: today))
        XCTAssertFalse(isUnaccounted(soldier(1, status: "tdy"), today: today))
        XCTAssertTrue(isSameDayState(Person(id: 1, status: "late", fromDate: today, toDate: today)))
        XCTAssertTrue(isSameDayState(Person(id: 1, status: "excused", fromDate: today, toDate: today)))
        XCTAssertFalse(isSameDayState(Person(id: 1, status: "late", fromDate: "", toDate: "")))
        XCTAssertFalse(isSameDayState(Person(id: 1, status: "late", fromDate: today, toDate: "2026-03-18")))
        XCTAssertFalse(isSameDayState(Person(id: 1, status: "tdy", fromDate: today, toDate: today)))
    }

    func testReasonFieldsAreVerbatim() {
        XCTAssertEqual(Set(REASON_FIELDS.keys), ["other", "excused"], "late deliberately has no reason box")
        XCTAssertEqual(REASON_FIELDS["other"]?.label, "Category")
        XCTAssertEqual(REASON_FIELDS["other"]?.placeholder, "e.g. Quarters, Staff Duty Recovery")
        XCTAssertEqual(REASON_FIELDS["other"]?.options, ["Quarters", "Staff Duty Recovery", "CQ Recovery", "Appointment", "Detail"])
        XCTAssertEqual(REASON_FIELDS["excused"]?.label, "Excused for")
        XCTAssertEqual(REASON_FIELDS["excused"]?.placeholder, "e.g. Sick call, appointment")
        XCTAssertEqual(REASON_FIELDS["excused"]?.options, ["Sick call", "Medical appointment", "Dental appointment",
                                                          "Family emergency", "Religious service", "Excused by CoC"])
    }

    func testRankSortUnknownRankFirst() {
        // indexOf() is -1 for a rank not on the list, so it sorts before COL.
        let sorted = [Person(id: 1, rank: "COL", last: "B"), Person(id: 2, rank: "CIV", last: "A"),
                      Person(id: 3, rank: "PVT", last: "C")].jsSorted(rankSort)
        XCTAssertEqual(sorted.map(\.id), [2, 1, 3])
    }
}
