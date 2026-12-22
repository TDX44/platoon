import XCTest
@testable import PlatoonCore

final class FormationRunTests: XCTestCase {
    private let today = "2026-03-17"

    func testForwardAndBackStayInTheQueue() {
        var run = FormationRun(ids: [1, 2])
        run.back()
        XCTAssertEqual(run.current, 1)
        XCTAssertNil(run.previous)
        run.advance()
        XCTAssertEqual([run.previous, run.current], [1, 2])
        run.advance(); run.advance()
        XCTAssertTrue(run.isDone)
        XCTAssertNil(run.current)
        run.back()
        XCTAssertEqual(run.current, 2)
    }

    func testAFailedAnswerIsAskedAgainAtTheEnd() {
        var run = FormationRun(ids: [1, 2, 3, 4])
        run.advance(); run.advance()
        run.askAgain(1)
        XCTAssertEqual(run.ids, [2, 3, 4, 1])
        XCTAssertEqual(run.current, 3, "the card on screen does not change")
        run.askAgain(3)
        run.askAgain(4)
        run.askAgain(99)
        XCTAssertEqual(run.ids, [2, 3, 4, 1], "on screen, still to come, unknown")
        XCTAssertEqual(run.index, 1)
    }

    func testTheLastAnswerFailingReopensTheQueue() {
        var run = FormationRun(ids: [1, 2])
        run.advance(); run.advance()
        run.askAgain(2)
        XCTAssertFalse(run.isDone)
        XCTAssertEqual(run.current, 2)
        XCTAssertEqual(run.ids.count, 2, "nobody is counted twice")
    }

    func testAskOnly() {
        var run = FormationRun(ids: [1, 2, 3, 4])
        run.advance()
        run.askOnly([2, 4])
        XCTAssertEqual(run.ids, [1, 3, 2, 4])
        XCTAssertEqual(run.current, 2)
        run.askOnly([9])
        XCTAssertEqual(run.current, 9, "somebody not asked before")
        run.askOnly([])
        XCTAssertTrue(run.isDone)
    }

    func testSoldiersWhoLeftTheRosterTakeNoCard() {
        var run = FormationRun(ids: [1, 2, 3, 4])
        run.advance(); run.advance()
        run.drop(notIn: [2, 4])
        XCTAssertEqual(run.ids, [2, 4])
        XCTAssertEqual(run.current, 4)
    }

    func testTallyAddsUpAndLeavesNoFormationOut() {
        let people = [
            Person(id: 1, status: "present", presentDate: today),
            Person(id: 2, status: "present", presentDate: "2026-03-16"),
            Person(id: 3, status: "leave"),
            Person(id: 4, status: "present", presentDate: today),
            Person(id: 5, status: "present", noFormation: true),
            Person(id: 6, status: "tdy", noFormation: true),
        ]
        let t = FormationTally(people, today: today, saving: [4])
        XCTAssertEqual([t.present, t.away, t.unaccounted, t.saving, t.assigned], [1, 1, 1, 1, 4])
    }

    func testNow() {
        XCTAssertNil(formationNow(Person(id: 1, status: "present", presentDate: "2026-03-16"), today: today))
        XCTAssertEqual(formationNow(Person(id: 1, status: "present", presentDate: today), today: today), "Now: Present")
        XCTAssertEqual(formationNow(Person(id: 1, status: "leave", fromDate: "2026-03-01", toDate: "2026-03-14"), today: today),
                       "Now: Leave, 1MAR – 14MAR")
        XCTAssertEqual(formationNow(Person(id: 1, status: "late", fromDate: today, toDate: today), today: today), "Now: Late")
    }

    func testTheBookingAnAnswerMakes() {
        for status in FORMATION_REASONS {
            let body = formationDraft(status, today: today).payload(today: today)
            XCTAssertEqual([body.status, body.fromDate, body.toDate, body.notes], [status, today, today, ""])
            XCTAssertNil(formationDraft(status, today: today).problem(today: today))
        }
        XCTAssertEqual(formationDraft("leave", to: "2026-03-30", today: today).payload(today: today).toDate, "2026-03-30")
        XCTAssertEqual(formationDraft("excused", reason: " Sick call ", today: today).payload(today: today).notes, "Sick call")
    }
}
