import PlatoonCore
import XCTest
@testable import PlatoonManager

/// Holds one request until the test lets it go, to choose who wins a race.
@MainActor
final class Gate {
    private var waiting: CheckedContinuation<Void, Never>?
    private var arrived: CheckedContinuation<Void, Never>?
    private var isWaiting = false
    private var used = false

    /// Called by the server; only the first caller is held.
    func hold() async {
        guard !used else { return }
        used = true
        await withCheckedContinuation { c in
            waiting = c
            isWaiting = true
            arrived?.resume()
            arrived = nil
        }
    }

    func untilReached() async {
        if isWaiting { return }
        await withCheckedContinuation { arrived = $0 }
    }

    func open() {
        waiting?.resume()
        waiting = nil
    }
}

final class TestClock: @unchecked Sendable {
    var now = Date()
}

@MainActor
class DemoTestCase: XCTestCase {
    var clock: TestClock!
    var demo: Demo!
    var server: DemoServer { demo.server }
    var session: SessionModel { demo.session }
    var store: RosterStore!

    override func setUp() async throws {
        clock = TestClock()
        // Midday in Chicago, so no test runs into midnight by itself.
        let duty = DutyDay(timeZoneIdentifier: DemoServer.timezone)
        clock.now = duty.date(from: duty.string(for: Date()))!
        let clock = clock!
        demo = Demo(.company, clock: { clock.now })
        await session.start()
        guard case .ready = session.state else { return XCTFail("not signed in: \(session.state)") }
        store = session.roster(for: 1)
        let loaded = await store.refresh()
        XCTAssertTrue(loaded)
    }

    func id(_ last: String) -> Int { server.person(named: last).id }
    func shown(_ last: String) -> Person { store.person(id(last))! }
    func requests(_ method: String, _ part: String = "") -> [DemoServer.Request] {
        server.log.filter { $0.method == method && (part.isEmpty || $0.path.contains(part)) }
    }

    /// Taps the tick and waits for it to settle.
    func mark(_ last: String, file: StaticString = #filePath, line: UInt = #line) async {
        guard case .started(let task) = store.markPresent(id(last)) else {
            return XCTFail("\(last) was not sent", file: file, line: line)
        }
        _ = await task.value
    }

    /// Lets tasks nobody waits on (the refresh after a save) run out.
    func settle() async {
        for _ in 0..<200 where store.isRefreshing || !store.saving.isEmpty { try? await Task.sleep(for: .milliseconds(5)) }
        try? await Task.sleep(for: .milliseconds(20))
    }
}

final class MarkPresentTests: DemoTestCase {
    func testAMarkShowsAtOnceThenIsSaved() async {
        let gate = Gate()
        server.onArrival = { if $0.isWrite { await gate.hold() } }
        XCTAssertTrue(isUnaccounted(shown("Juniper"), today: store.today))
        guard case .started(let task) = store.markPresent(id("Juniper")) else { return XCTFail() }
        XCTAssertTrue(isPresentToday(shown("Juniper"), today: store.today), "before any answer")
        XCTAssertTrue(store.saving.contains(id("Juniper")))
        await gate.untilReached()
        XCTAssertEqual(server.person(named: "Juniper").presentDate, "")
        gate.open()
        _ = await task.value
        XCTAssertEqual(server.person(named: "Juniper").presentDate, store.today)
        XCTAssertTrue(isPresentToday(shown("Juniper"), today: store.today))
        XCTAssertTrue(store.saving.isEmpty)
        let put = requests("PUT").first
        XCTAssertEqual(put?.body, ["status": "present", "present_date": store.today, "only_if_unaccounted": "true"])
        XCTAssertNotNil(session.notices.toast?.undo)
        XCTAssertTrue(session.notices.problems.isEmpty)
    }

    func testEveryFailurePutsTheRowBackAndSaysSo() async {
        let before = shown("Juniper")
        for fault in [DemoServer.Fault.offline, .error500, .badGateway, .busy, .rateLimited, .conflict] {
            server.fault = fault
            session.notices.clear()
            await mark("Juniper")
            await settle()
            XCTAssertEqual(shown("Juniper"), before, fault.rawValue)
            XCTAssertEqual(session.notices.problems.count, 1, fault.rawValue)
            XCTAssertNil(session.notices.toast, fault.rawValue)
            XCTAssertEqual(server.person(named: "Juniper").presentDate, "")
        }
        server.fault = nil
        await mark("Juniper")
        XCTAssertTrue(session.notices.problems.isEmpty, "a save that works clears the soldier's own failure")
    }

    func testAWriteWithAnUnknownOutcomeIsSentOnceAndLookedUp() async {
        server.fault = .lost
        await mark("Juniper")
        XCTAssertEqual(requests("PUT").count, 1, "never sent again")
        // The server had done it. The refresh found that out; the app says so.
        XCTAssertTrue(isPresentToday(shown("Juniper"), today: store.today))
        XCTAssertTrue(session.notices.problems.first?.text.contains("present") == true)

        // And with nothing to check against, it does not claim either way.
        server.faultOn = .all
        server.fault = .badGateway
        await mark("Greystone")
        XCTAssertEqual(requests("PUT").count, 2)
        XCTAssertTrue(isUnaccounted(shown("Greystone"), today: store.today))
        XCTAssertTrue(session.notices.problems.last?.text.contains("can't be refreshed") == true)
    }

    func testSkippedBecauseTheyAreAway() async {
        // Another leader books leave this roster has not seen.
        server.book(id("Juniper"), "leave", from: store.today, to: server.day(14))
        XCTAssertTrue(isUnaccounted(shown("Juniper"), today: store.today))
        await mark("Juniper")
        XCTAssertEqual(shown("Juniper").status, "leave")
        XCTAssertEqual(shown("Juniper").toDate, server.day(14))
        XCTAssertTrue(session.notices.problems.first?.text.contains("Leave") == true)
        XCTAssertNil(session.notices.toast?.undo)
        XCTAssertEqual(server.events.first { $0.personId == id("Juniper") }?.state, "active", "the leave is untouched")
    }

    func testSkippedBecauseSomebodyElseMarkedThem() async {
        server.people[server.people.firstIndex { $0.last == "Juniper" }!].presentDate = store.today
        await mark("Juniper")
        XCTAssertTrue(isPresentToday(shown("Juniper"), today: store.today))
        XCTAssertNil(session.notices.toast?.undo, "it is not this leader's mark to undo")
        XCTAssertTrue(session.notices.toast?.text.contains("already") == true)
    }

    func testUndo() async {
        await mark("Juniper")
        session.notices.toast?.undo?()
        XCTAssertTrue(isUnaccounted(shown("Juniper"), today: store.today), "at once")
        await settle()
        XCTAssertEqual(server.person(named: "Juniper").presentDate, "")
        XCTAssertEqual(requests("PUT").last?.body, ["present_date": ""])

        // A failed undo leaves them present, and says so.
        await mark("Juniper")
        server.fault = .offline
        _ = await store.unmarkPresent(id("Juniper"))?.value
        XCTAssertTrue(isPresentToday(shown("Juniper"), today: store.today))
        XCTAssertTrue(session.notices.problems.first?.text.contains("still marked present") == true)
    }

    func testADoubleTapSendsOne() async {
        guard case .started(let first) = store.markPresent(id("Juniper")) else { return XCTFail() }
        guard case .nothingToDo = store.markPresent(id("Juniper")) else { return XCTFail("a second one was sent") }
        XCTAssertNil(store.unmarkPresent(id("Juniper")))
        _ = await first.value
        XCTAssertEqual(requests("PUT").count, 1)
    }

    func testOneFailureLeavesAnotherSaveAlone() async {
        let gate = Gate()
        let slow = id("Juniper")
        server.onArrival = { if $0.isWrite, $0.path.hasSuffix("/\(slow)") { await gate.hold() } }
        guard case .started(let task) = store.markPresent(slow) else { return XCTFail() }
        await gate.untilReached()
        server.fault = .error500
        await mark("Greystone")
        await settleReads()
        XCTAssertTrue(isUnaccounted(shown("Greystone"), today: store.today))
        XCTAssertTrue(isPresentToday(shown("Juniper"), today: store.today), "still being saved")
        XCTAssertTrue(store.saving.contains(slow))
        server.fault = nil
        gate.open()
        _ = await task.value
        XCTAssertTrue(isPresentToday(shown("Juniper"), today: store.today))
    }

    private func settleReads() async {
        for _ in 0..<200 where store.isRefreshing { try? await Task.sleep(for: .milliseconds(5)) }
    }

    func testARefreshLandingMidSaveDoesNotHideTheMark() async {
        let gate = Gate()
        server.onArrival = { if $0.isWrite { await gate.hold() } }
        guard case .started(let task) = store.markPresent(id("Juniper")) else { return XCTFail() }
        await gate.untilReached()
        await store.refresh()   // the server still has them unaccounted
        XCTAssertTrue(isPresentToday(shown("Juniper"), today: store.today))
        gate.open()
        _ = await task.value
        XCTAssertTrue(isPresentToday(shown("Juniper"), today: store.today))
    }

    func testAnOldRefreshLandingAfterTheSaveDoesNotUndoIt() async {
        let gate = Gate()
        server.beforeReply = { if $0.line == "GET /api/personnel" { await gate.hold() } }
        let refresh = Task { await store.refresh() }
        await gate.untilReached()   // the answer is made up, from before the mark
        await mark("Juniper")
        gate.open()
        _ = await refresh.value
        XCTAssertTrue(isPresentToday(shown("Juniper"), today: store.today))
        XCTAssertEqual(shown("Fairmount").upcomingEvents.count, 1, "and the rest of it was taken")
    }

    func testASlowOlderRefreshNeverReplacesANewerOne() async {
        let gate = Gate()
        server.beforeReply = { if $0.line == "GET /api/personnel" { await gate.hold() } }
        let old = Task { await store.refresh() }
        await gate.untilReached()
        server.book(id("Juniper"), "leave", from: store.today, to: server.day(3))
        await store.refresh()
        XCTAssertEqual(shown("Juniper").status, "leave")
        gate.open()
        _ = await old.value
        XCTAssertEqual(shown("Juniper").status, "leave")
    }

    func testASaveFromOneRosterMakesTheOthersReload() async {
        // Juniper is in 1st Squad, so on the company's roster and the squad's.
        let squad = session.roster(for: 3)
        await squad.refresh()
        XCTAssertFalse(squad.needsRefresh)
        await mark("Juniper")
        XCTAssertFalse(store.needsRefresh, "the roster that saved it has the server's answer")
        XCTAssertTrue(squad.needsRefresh)
        await squad.refresh()
        XCTAssertFalse(squad.needsRefresh)
        XCTAssertEqual(squad.person(id("Juniper")).map { isPresentToday($0, today: squad.today) }, true)
    }

    func testAPresentMarkEndsAtMidnight() async {
        await mark("Juniper")
        clock.now = clock.now.addingTimeInterval(24 * 3600)
        XCTAssertTrue(session.tick())
        XCTAssertTrue(isUnaccounted(shown("Juniper"), today: store.today))
        XCTAssertNil(session.todayCounts(1), "yesterday's counts are not today's")
        await session.refreshUnits()
        XCTAssertEqual(session.todayCounts(1)?.present, 0)
    }
}

final class EndingAnAbsenceTests: DemoTestCase {
    func testItAsksFirstAndSendsNothing() async {
        for last in ["Dunmore", "Eastvale", "Oakhurst", "Thornbury"] {
            guard case .needsConfirmation(let prompt) = store.markPresent(id(last)) else { return XCTFail(last) }
            XCTAssertEqual(prompt.person.last, last)
        }
        XCTAssertTrue(requests("PUT").isEmpty)
        XCTAssertEqual(shown("Dunmore").status, "leave")
    }

    func testConfirmedItEndsAndCannotBeUndone() async {
        guard case .needsConfirmation(let prompt) = store.markPresent(id("Dunmore")) else { return XCTFail() }
        let leave = prompt.person
        _ = await store.endAbsence(prompt)?.value
        XCTAssertEqual(requests("PUT").first?.body, [
            "status": "present", "present_date": store.today, "notes": "",
            "seen_status": "leave", "seen_from_date": leave.fromDate, "seen_to_date": leave.toDate])
        XCTAssertTrue(isPresentToday(shown("Dunmore"), today: store.today))
        XCTAssertEqual(server.events.first { $0.personId == id("Dunmore") }?.state, "completed")
        XCTAssertNotNil(session.notices.toast)
        XCTAssertNil(session.notices.toast?.undo)
    }

    /// Late, excused, FTR, and a pass that is over today: nothing is left to lose.
    func testTheseNeedNoQuestionAndOfferNoUndo() async {
        for last in ["Hollowell", "Ironwood", "Vantage", "Marlowe"] {
            await mark(last)
            XCTAssertTrue(isPresentToday(shown(last), today: store.today), last)
            XCTAssertNotNil(session.notices.toast, last)
            XCTAssertNil(session.notices.toast?.undo, last)
        }
        XCTAssertTrue(session.notices.problems.isEmpty)
    }

    /// The row goes as it is ticked and the next slides under the finger.
    func testTheSecondHalfOfADoubleTapIsNotAMark() {
        var now: TimeInterval = 100
        let taps = DoubleTapGuard { now }
        let spot = CGPoint(x: 340, y: 400)
        XCTAssertTrue(taps.accepts(at: spot))
        now += 0.15
        XCTAssertFalse(taps.accepts(at: CGPoint(x: 340, y: 396)), "the next soldier, in the same place")
        now += 0.15
        XCTAssertFalse(taps.accepts(at: spot), "nor the third tap")
        now += 0.1
        XCTAssertTrue(taps.accepts(at: CGPoint(x: 340, y: 470)), "another row, on purpose")
        now += 0.4
        XCTAssertTrue(taps.accepts(at: CGPoint(x: 340, y: 470)), "time enough to have read the name")
    }

    func testATickOnAStaleLateRowDoesNotEndTheLeaveBookedSince() async {
        server.book(id("Hollowell"), "leave", from: store.today, to: server.day(14))
        await mark("Hollowell")
        XCTAssertTrue(requests("PUT").isEmpty, "nothing was sent")
        XCTAssertEqual(shown("Hollowell").status, "leave", "the refresh shows it")
        XCTAssertTrue(session.notices.problems.first?.text.contains("Leave") == true)
    }

    func testLeaveBookedBetweenTheLookAndTheMarkSurvives() async {
        let person = id("Hollowell")
        var leave: Absence?
        server.onArrival = { [server] request in
            if request.method == "PUT", leave == nil {
                leave = server.book(person, "leave", from: server.today, to: server.day(14))
            }
        }
        await mark("Hollowell")
        await settle()
        XCTAssertEqual(requests("PUT").count, 1)
        XCTAssertEqual(leave.flatMap { server.event($0.id) }?.state, "active")
        XCTAssertEqual(shown("Hollowell").status, "leave", "the refresh shows it")
        XCTAssertEqual(session.notices.problems.count, 1)
        XCTAssertNil(session.notices.toast)
    }

    func testAFailureKeepsTheAbsence() async {
        let before = shown("Dunmore")
        server.fault = .error500
        guard case .needsConfirmation(let prompt) = store.markPresent(id("Dunmore")) else { return XCTFail() }
        _ = await store.endAbsence(prompt)?.value
        XCTAssertEqual(shown("Dunmore"), before)
        XCTAssertEqual(session.notices.problems.count, 1)
    }
}
