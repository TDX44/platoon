import PlatoonCore
import XCTest
@testable import PlatoonManager

/// The directory, availability and duty roster: what is on screen when an
/// answer is slow, wrong or missing.
final class DirectoryTests: DemoTestCase {
    func testRowsAndSearch() async {
        let model = DirectoryModel(session: session, unitId: 1)
        await model.reload()
        XCTAssertEqual(model.people.value?.count, 24)
        XCTAssertEqual(model.people.value?.first?.last, "Alderwick")
        XCTAssertEqual(model.matching("sgt fair").map(\.last), ["Fairmount"])
        XCTAssertEqual(model.matching("fairmount").first?.next?.status, "leave")
        XCTAssertEqual(requests("GET", "directory").last?.query, ["unit": "1"])
    }

    func testOnlyResolvedNumbersCanBeDialled() async throws {
        let model = DirectoryModel(session: session, unitId: 1)
        await model.reload()
        func use(_ last: String) throws -> PhoneUse { phoneUse(try XCTUnwrap(model.matching(last).first).phone) }
        XCTAssertEqual(try use("Greystone"), .text("DSN 312-555-0100"))
        XCTAssertEqual(try use("Kingsford"), .text("254-555-0110 x204"))
        XCTAssertEqual(try use("Larkspur"), .dial(shown: "+44 20 7946 0958", e164: "+442079460958"))
        XCTAssertEqual(try use("Juniper"), .none)
    }

    func testAFailedReloadKeepsTheListAndSaysSo() async {
        let model = DirectoryModel(session: session, unitId: 1)
        server.fault = .offline; server.faultOn = .reads
        await model.reload()
        XCTAssertNil(model.people.value)
        XCTAssertNotNil(model.people.error)
        server.fault = nil
        await model.reload()
        XCTAssertNil(model.people.error)
        server.fault = .error500
        await model.reload()
        XCTAssertEqual(model.people.value?.count, 24)
        XCTAssertNotNil(model.people.error)
        XCTAssertNotNil(model.people.loadedAt)
    }

    func testASaveAnywhereMakesItBehind() async {
        let model = DirectoryModel(session: session, unitId: 1)
        await model.reload()
        XCTAssertFalse(model.people.isBehind(session))
        await mark("Juniper")
        XCTAssertTrue(model.people.isBehind(session))
    }

    func testA401SignsOutFromAnyScreen() async {
        let model = DirectoryModel(session: session, unitId: 1)
        server.fault = .locked; server.faultOn = .reads
        await model.reload()
        guard case .locked = session.state else { return XCTFail("\(session.state)") }
        XCTAssertNil(model.people.error, "the session screen says it")
    }
}

final class AvailabilityTests: DemoTestCase {
    private var model: AvailabilityModel!

    override func setUp() async throws {
        try await super.setUp()
        model = AvailabilityModel(session: session, unitId: 1)
    }


    func testAPartOfTheRangeIsNotFree() async throws {
        await model.reload()
        XCTAssertTrue(model.answer.value!.available.contains { $0.last == "Fairmount" }, "leave starts in 12 days")
        let load = model.ask(AvailabilityQuestion(from: session.today, to: server.day(13)))
        XCTAssertNil(model.answer.value, "the old answer goes at once")
        await load?.value
        let a = try XCTUnwrap(model.answer.value)
        XCTAssertFalse(a.available.contains { $0.last == "Fairmount" })
        XCTAssertEqual(a.partly.first { $0.last == "Fairmount" }?.days, [server.day(12), server.day(13)])
        XCTAssertTrue(a.away.contains { $0.last == "Eastvale" })
        XCTAssertEqual(requests("GET", "availability").last?.query, ["unit": "1", "date": session.today, "to": server.day(13)])
    }

    func testNotFromTodaysStatus() async throws {
        // Late today, free tomorrow.
        let load = model.ask(AvailabilityQuestion(from: server.day(1)))
        await load?.value
        XCTAssertTrue(try XCTUnwrap(model.answer.value).available.contains { $0.last == "Hollowell" })
    }

    func testASlowOldAnswerDoesNotReplaceANewerOne() async {
        let gate = Gate()
        let first = session.today
        server.beforeReply = { if $0.path == "/api/availability", $0.query["date"] == first { await gate.hold() } }
        let slow = Task { await model.reload() }
        await gate.untilReached()
        model.ask(AvailabilityQuestion(from: server.day(5)))
        for _ in 0..<400 where model.answer.value == nil { try? await Task.sleep(for: .milliseconds(5)) }
        XCTAssertEqual(model.answer.value?.date, server.day(5))
        gate.open()
        await slow.value
        XCTAssertEqual(model.answer.value?.date, server.day(5))
        XCTAssertFalse(model.answer.isLoading)
    }

    func testAFailedLoadLeavesNoAnswerUnderTheNewDate() async {
        await model.reload()
        server.fault = .offline; server.faultOn = .reads
        let load = model.ask(AvailabilityQuestion(from: server.day(3)))
        await load?.value
        XCTAssertNil(model.answer.value)
        XCTAssertNotNil(model.answer.error)
    }

    func testTodayMovesOnAtMidnightButAChosenDayStays() async {
        await model.reload()
        clock.now += 86_400
        session.tick()
        await model.reload()
        XCTAssertEqual(model.answer.value?.date, session.today)
        let chosen = server.day(4)
        model.ask(AvailabilityQuestion(from: chosen))
        clock.now += 86_400
        session.tick()
        await model.reload()
        XCTAssertEqual(model.answer.value?.date, chosen)
    }
}

final class DutyTests: DemoTestCase {
    private var model: DutyModel!

    override func setUp() async throws {
        try await super.setUp()
        model = DutyModel(store: store)
        await model.reload()
    }


    func testADayAndItsClashes() async {
        XCTAssertEqual(model.entries.value?.map(\.last), ["Larkspur", "Dunmore", "Northgate"])
        XCTAssertNotNil(model.entries.value?.first { $0.last == "Dunmore" }?.conflict, "on leave")
        XCTAssertNotNil(model.away.value?[id("Dunmore")])
        XCTAssertNil(model.away.value?[id("Larkspur")])
        let load = model.go(to: server.day(1))
        XCTAssertNil(model.entries.value, "yesterday's list is not tomorrow's")
        XCTAssertNil(model.away.value)
        await load?.value
        XCTAssertEqual(model.entries.value?.map(\.dutyType), ["Driver", "Staff Duty"])
    }

    func testAddGoesThroughBulkOnce() async throws {
        let outcome = await model.add("CQ", shown("Juniper"), notes: " 0600 ", on: model.day)
        XCTAssertEqual(outcome, .saved)
        XCTAssertTrue(model.entries.value!.contains { $0.last == "Juniper" && $0.notes == "0600" })
        XCTAssertEqual(requests("POST", "duty").map(\.path), ["/api/duty/bulk"])
        // Again: nothing is added, and it says so.
        let again = await model.add("CQ", shown("Juniper"), notes: "other", on: model.day)
        XCTAssertEqual(again, .saved)
        XCTAssertEqual(server.duties.filter { $0.last == "Juniper" }.map(\.notes), ["0600"])
        XCTAssertTrue(session.notices.toast!.text.contains("already had CQ"))
    }

    func testAClashWarnsAndDoesNotBlock() async {
        let outcome = await model.add("Driver", shown("Eastvale"), notes: "", on: model.day)
        XCTAssertEqual(outcome, .saved)
        XCTAssertNotNil(model.entries.value?.first { $0.last == "Eastvale" }?.conflict)
    }

    func testALostAnswerIsLookedUp() async {
        server.fault = .lost
        let outcome = await model.add("CQ", shown("Juniper"), notes: "", on: model.day)
        XCTAssertEqual(outcome, .saved, "it is on the roster")
        XCTAssertEqual(server.duties.filter { $0.last == "Juniper" }.count, 1)
        server.fault = .badGateway
        guard case .failed(let message) = await model.add("CQ", shown("Greystone"), notes: "", on: model.day) else { return XCTFail() }
        XCTAssertTrue(message.contains("not on the roster"))
        server.fault = .lost; server.faultOn = .all
        guard case .unknown = await model.add("CQ", shown("Ironwood"), notes: "", on: model.day) else { return XCTFail() }
        XCTAssertEqual(requests("POST", "duty").count, 3, "each sent once")
    }

    func testRemove() async throws {
        let entry = try XCTUnwrap(model.entries.value?.first)
        server.fault = .offline
        guard case .failed = await model.remove(entry) else { return XCTFail() }
        XCTAssertTrue(model.entries.value!.contains(entry))
        server.fault = nil
        let removed = await model.remove(entry)
        XCTAssertEqual(removed, .saved)
        XCTAssertFalse(model.entries.value!.contains(entry))
        // Somebody else was first.
        let next = try XCTUnwrap(model.entries.value?.first)
        server.duties.removeAll()
        let gone = await model.remove(next)
        XCTAssertEqual(gone, .saved)
        XCTAssertFalse(model.entries.value!.contains(next))
        XCTAssertTrue(session.notices.toast!.text.contains("already"))
    }

    func testWithoutTheConflictsADutyCanStillBeEntered() async {
        server.beforeReply = nil
        server.fault = .offline; server.faultOn = .reads
        let load = model.go(to: server.day(2))
        await load?.value
        XCTAssertNil(model.away.value)
        XCTAssertNotNil(model.away.error)
        server.fault = nil
        let outcome = await model.add("CQ", shown("Juniper"), notes: "", on: server.day(2))
        XCTAssertEqual(outcome, .saved)
    }
}
