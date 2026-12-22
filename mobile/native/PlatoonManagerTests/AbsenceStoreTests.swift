import PlatoonCore
import XCTest
@testable import PlatoonManager

final class AbsenceStoreTests: DemoTestCase {
    private func running(_ last: String) async throws -> Absence {
        let rows = try await store.absences(of: id(last))
        return try XCTUnwrap(rows.first { $0.state == "active" })
    }

    func testBookingLeave() async {
        var draft = AbsenceDraft(today: store.today)
        draft.status = "leave"
        let refused = await store.save(draft, for: id("Juniper"))
        XCTAssertEqual(refused, .failed("Leave needs an end date."))
        XCTAssertTrue(requests("POST", "schedule").isEmpty)

        draft.setTo(server.day(5))
        let saved = await store.save(draft, for: id("Juniper"))
        XCTAssertEqual(saved, .saved)
        XCTAssertEqual(shown("Juniper").status, "leave", "before the refresh lands")
        await settle()
        XCTAssertEqual(shown("Juniper").toDate, server.day(5))
        XCTAssertEqual(requests("POST", "schedule").count, 1)
    }

    func testBookingAheadLeavesTodayAlone() async {
        var draft = AbsenceDraft(today: store.today)
        draft.status = "tdy"; draft.setFrom(server.day(3)); draft.school = "Air Assault School"; draft.location = "Fort Sample"
        let saved = await store.save(draft, for: id("Juniper"))
        XCTAssertEqual(saved, .saved)
        XCTAssertTrue(isUnaccounted(shown("Juniper"), today: store.today))
        XCTAssertEqual(shown("Juniper").upcomingEvents.map(\.notes), ["Air Assault School - Fort Sample"])
    }

    func testAnEditIsAlwaysAPutOnTheRunningRow() async throws {
        let row = try await running("Dunmore")
        let count = server.events.count
        var draft = AbsenceDraft(editing: row, today: store.today)
        draft.setTo(server.day(12))
        let saved = await store.save(draft, for: id("Dunmore"))
        XCTAssertEqual(saved, .saved)
        await settle()
        XCTAssertTrue(requests("POST", "schedule").isEmpty)
        XCTAssertEqual(requests("PUT").map(\.path), ["/api/schedules/\(row.id)"])
        XCTAssertEqual(requests("PUT").first?.body["notes"], "Family visit", "leave has no notes field; they are kept")
        XCTAssertEqual(server.events.count, count)
        XCTAssertEqual(shown("Dunmore").toDate, server.day(12))
    }

    func testAnEditKeepsTheLocationColumn() async throws {
        let row = try await running("Thornbury")
        var draft = AbsenceDraft(editing: row, today: store.today)
        XCTAssertEqual([draft.school, draft.location], ["Airborne School", "Fort Sample"])
        draft.setTo(server.day(20))
        let saved = await store.save(draft, for: id("Thornbury"))
        XCTAssertEqual(saved, .saved)
        XCTAssertEqual(server.event(row.id)?.location, "Fort Sample")
        XCTAssertEqual(server.event(row.id)?.notes, "Airborne School")
    }

    func testMovingTheRunningOneIntoTheFutureReturnsThemToTheRoster() async throws {
        var draft = AbsenceDraft(editing: try await running("Dunmore"), today: store.today)
        draft.setFrom(server.day(2))
        let saved = await store.save(draft, for: id("Dunmore"))
        XCTAssertEqual(saved, .saved)
        XCTAssertTrue(isUnaccounted(shown("Dunmore"), today: store.today))
        XCTAssertEqual(shown("Dunmore").upcomingEvents.count, 1)
    }

    func testABookingThatWouldEndTheRunningOneAsksFirst() async throws {
        let leave = try await running("Dunmore")
        var draft = AbsenceDraft(today: store.today)
        draft.status = "excused"; draft.reason = "Sick call"
        let first = await store.save(draft, for: id("Dunmore"))
        XCTAssertEqual(first, .wouldEnd(leave))
        XCTAssertTrue(requests("POST", "schedule").isEmpty)
        let second = await store.save(draft, for: id("Dunmore"), ending: leave)
        XCTAssertEqual(second, .saved)
        XCTAssertEqual(server.event(leave.id)?.state, "completed")
    }

    func testABookingThatStartsBeforeTheRunningOneIsNotSent() async throws {
        // The server would file the new one as history and keep the old one.
        let leave = try await running("Dunmore")
        var draft = AbsenceDraft(today: store.today)
        draft.status = "tdy"; draft.setFrom(server.day(-6)); draft.setTo(server.day(20))
        guard case .failed(let message) = await store.save(draft, for: id("Dunmore")) else { return XCTFail("it was not refused") }
        XCTAssertTrue(message.contains(absenceTitle(leave)), message)
        XCTAssertTrue(requests("POST", "schedule").isEmpty)
        XCTAssertEqual(server.event(leave.id)?.state, "active")
        XCTAssertFalse(store.saving.contains(id("Dunmore")))
    }

    func testTheQuestionAlsoCoversLeaveTheRosterHasNotSeen() async {
        let leave = server.book(id("Juniper"), "leave", from: store.today, to: server.day(14))
        var draft = AbsenceDraft(today: store.today)
        draft.status = "late"
        let outcome = await store.save(draft, for: id("Juniper"))
        XCTAssertEqual(outcome, .wouldEnd(leave))
        XCTAssertEqual(server.event(leave.id)?.state, "active")
    }

    func testAConflictIsShownAndNothingChanges() async throws {
        // Another copy of the same leave is booked ahead; the edit lands on it.
        let row = server.book(id("Fairmount"), "leave", from: server.day(40), to: server.day(50))
        let twin = server.events.first { $0.personId == id("Fairmount") && $0.id != row.id }!
        var draft = AbsenceDraft(editing: row, today: store.today)
        draft.setFrom(twin.fromDate); draft.setTo(twin.toDate)
        let outcome = await store.save(draft, for: id("Fairmount"))
        XCTAssertEqual(outcome, .failed("That absence is already booked."))
        XCTAssertEqual(server.event(row.id)?.fromDate, server.day(40))
    }

    func testAnUnansweredSaveIsNotRepeated() async {
        server.fault = .lost
        var draft = AbsenceDraft(today: store.today)
        draft.status = "leave"; draft.setTo(server.day(5))
        guard case .unknown = await store.save(draft, for: id("Juniper")) else { return XCTFail() }
        XCTAssertEqual(requests("POST", "schedule").count, 1)
        XCTAssertEqual(shown("Juniper").status, "leave", "the refresh found it saved")
    }

    func testCancellingOneOfASeriesLeavesTheRest() async {
        let series = server.events.filter { $0.personId == id("Greystone") && $0.seriesId != nil }
        XCTAssertEqual(series.count, 3)
        let outcome = await store.cancel(series[0], for: id("Greystone"))
        XCTAssertEqual(outcome, .saved)
        XCTAssertEqual(requests("DELETE").map(\.path), ["/api/schedules/\(series[0].id)"])
        XCTAssertEqual(shown("Greystone").upcomingEvents.count, 2)
    }

    func testCancellingTheRunningOneReturnsThemUnaccounted() async throws {
        let row = try await running("Oakhurst")
        let outcome = await store.cancel(row, for: id("Oakhurst"))
        XCTAssertEqual(outcome, .saved)
        XCTAssertTrue(isUnaccounted(shown("Oakhurst"), today: store.today))
    }
}

/// What a request's status does to the whole app.
final class SessionRoutingTests: DemoTestCase {
    func testA402LocksTheAppFromAnyWrite() async {
        server.fault = .locked
        await mark("Juniper")
        guard case .locked = session.state else { return XCTFail("\(session.state)") }
        XCTAssertTrue(session.units.isEmpty)
        XCTAssertTrue(session.notices.problems.isEmpty)
    }

    func testA402FromTheFormAndFromARefresh() async {
        server.fault = .locked
        var draft = AbsenceDraft(today: store.today)
        draft.status = "late"
        let outcome = await store.save(draft, for: id("Juniper"))
        XCTAssertEqual(outcome, .sessionEnded)
        guard case .locked = session.state else { return XCTFail() }

        server.fault = nil
        await session.bootstrap()
        guard case .ready = session.state else { return XCTFail() }
        server.fault = .locked; server.faultOn = .reads
        await session.roster(for: 1).refresh()
        guard case .locked = session.state else { return XCTFail() }
    }

    func testAnInactiveAccount() async {
        server.fault = .inactive
        await mark("Juniper")
        guard case .inactive = session.state else { return XCTFail("\(session.state)") }
    }

    func testAnOutageNeverSignsOut() async {
        server.faultOn = .all
        for fault in [DemoServer.Fault.offline, .busy, .error500, .badGateway] {
            server.fault = fault
            let people = store.people
            let ok = await store.refresh()
            XCTAssertFalse(ok)
            XCTAssertNotNil(store.loadError)
            XCTAssertEqual(store.people, people, "what was on screen stays")
            guard case .ready = session.state else { return XCTFail(fault.rawValue) }
        }
        server.fault = nil
        await store.refresh()
        XCTAssertNil(store.loadError)
    }

    func testAReadIsRepeatedThroughAShortOutage() async {
        server.fault = .busy; server.faultOn = .reads
        server.onArrival = { [server] _ in server.fault = nil }
        let before = requests("GET", "personnel").count
        let ok = await store.refresh()
        XCTAssertTrue(ok)
        XCTAssertGreaterThanOrEqual(requests("GET", "personnel").count, before + 1)
    }
}
