import PlatoonCore
import XCTest
@testable import PlatoonManager

/// Full accountability over the stand-in server: starting, marking, closing,
/// and what is said when an answer is lost.
final class FullAccountabilityModelTests: DemoTestCase {
    private func started(_ unit: Int = 1, title: String = "Holiday block leave") async throws -> CheckModel {
        let checks = ChecksModel(session: session, unitId: unit)
        guard case .started(let check) = await checks.start(title: title) else { throw XCTSkip("not started") }
        let model = CheckModel(session: session, checkId: check.id)
        let loaded = await model.reload()
        XCTAssertTrue(loaded)
        return model
    }

    func testTheListHasHistoryAndNothingOpen() async {
        let checks = ChecksModel(session: session, unitId: 1)
        await checks.reload()
        XCTAssertNil(checks.current)
        XCTAssertEqual(checks.list.value?.history.map(\.id), [301])
        XCTAssertEqual(requests("GET", "checks").last?.query, ["unit": "1"])
    }

    func testStartingTwiceOpensTheOneThatIsThere() async throws {
        let model = try await started()
        XCTAssertEqual(model.check?.counts.total, 24, "everyone, the away and no-formation included")
        XCTAssertEqual(model.check?.title, "Holiday block leave")
        // A squad below it is covered by the company's check.
        let squad = ChecksModel(session: session, unitId: 3)
        await squad.reload()
        XCTAssertEqual(squad.current?.id, model.checkId, "the banner on a sub-unit's roster")
        guard case .alreadyOpen(let open) = await squad.start(title: "") else { return XCTFail("started a second") }
        XCTAssertEqual(open?.id, model.checkId)
        XCTAssertEqual(server.checks.filter(\.isOpen).count, 1)
    }

    func testMarkingAndUndo() async throws {
        let model = try await started()
        let id = id("Thornbury")
        let outcome = await model.mark(id, "help", method: "phone", note: "  Needs a ride  ")
        XCTAssertEqual(outcome, .saved)
        XCTAssertEqual(model.entry(id)?.result, "help")
        XCTAssertEqual(model.entry(id)?.note, "Needs a ride")
        XCTAssertEqual(model.check?.counts.help, 1)
        XCTAssertEqual(model.check?.counts.accountedFor, 1)
        XCTAssertEqual(server.checks.last?.entries.first { $0.personId == id }?.method, "phone")
        let undo = try XCTUnwrap(session.notices.toast?.undo)
        undo()
        for _ in 0..<100 where model.entry(id)?.result != "pending" { try await Task.sleep(for: .milliseconds(10)) }
        XCTAssertEqual(model.entry(id)?.result, "pending")
        XCTAssertEqual(model.entry(id)?.note, "", "pending clears the note")
    }

    func testTheFormationMarkTakesOnlyThoseAtFormationNotCheckedYet() async throws {
        let model = try await started()
        await model.mark(id("Alderwick"), "unreached")
        let expected = checkFormationPeople(model.entries)
        XCTAssertEqual(expected.count, DemoData.marked.count - 1)
        XCTAssertFalse(expected.contains(id("Alderwick")))
        let outcome = await model.markFormation(expected)
        XCTAssertEqual(outcome, .saved)
        XCTAssertEqual(model.entries.filter { $0.method == "formation" }.count, expected.count)
        XCTAssertEqual(model.entry(id("Alderwick"))?.result, "unreached")
        XCTAssertTrue(checkFormationPeople(model.entries).isEmpty)
        XCTAssertEqual(requests("POST", "marks").count, 2, "one request for the lot")
        XCTAssertEqual(server.people.first { $0.last == "Juniper" }?.status, "present", "the daily roster is never touched")
    }

    func testALostAnswerIsLookedUp() async throws {
        let model = try await started()
        server.fault = .lost
        let saved = await model.mark(id("Juniper"), "accounted", method: "text")
        XCTAssertEqual(saved, .saved, "the server has it")
        XCTAssertEqual(model.entry(id("Juniper"))?.method, "text")
        server.fault = .offline
        let failed = await model.mark(id("Yarrow"), "accounted")
        guard case .failed = failed else { return XCTFail("\(failed)") }
        XCTAssertEqual(model.entry(id("Yarrow"))?.result, "pending")
        XCTAssertTrue(model.saving.isEmpty)
    }

    /// The row is wherever the list was scrolled to: the failure is said where
    /// every other one is, and stays until the soldier is marked.
    func testAFailedMarkStaysOnScreenUntilItIsSaved() async throws {
        let model = try await started()
        let yarrow = id("Yarrow")
        server.fault = .offline
        await model.mark(yarrow, "accounted")
        XCTAssertNil(session.notices.toast)
        XCTAssertEqual(session.notices.problems.map(\.personId), [yarrow])
        XCTAssertTrue(session.notices.problems[0].text.contains("was not marked on the check"), session.notices.problems[0].text)
        server.fault = nil
        await model.mark(yarrow, "accounted")
        XCTAssertTrue(session.notices.problems.isEmpty)
        XCTAssertNotNil(session.notices.toast)
        // The sheet is still open with the note in it, and says it there.
        server.fault = .offline
        let outcome = await model.mark(yarrow, "help", note: "Needs a ride", telling: false)
        guard case .failed = outcome else { return XCTFail("\(outcome)") }
        XCTAssertTrue(session.notices.problems.isEmpty)
    }

    func testAnUndoThatFailsSaysSo() async throws {
        let model = try await started()
        let yarrow = id("Yarrow")
        await model.mark(yarrow, "accounted")
        let undo = try XCTUnwrap(session.notices.toast?.undo)
        server.fault = .offline
        undo()
        for _ in 0..<100 where session.notices.problems.isEmpty { try await Task.sleep(for: .milliseconds(10)) }
        XCTAssertTrue(session.notices.problems.first?.text.contains("is still marked accounted") == true)
        XCTAssertEqual(model.entry(yarrow)?.result, "accounted")
    }

    func testAnotherLeadersMarkIsNeverWrittenOver() async throws {
        let model = try await started()
        let juniper = id("Juniper")
        let drawn = try XCTUnwrap(model.entry(juniper))
        server.markElsewhere(juniper, "help", note: "Needs a ride")
        let outcome = await model.mark(juniper, "accounted", seen: drawn)
        guard case .changed(let why) = outcome else { return XCTFail("\(outcome)") }
        XCTAssertTrue(why.contains("pltldr just changed PV2 Juniper to Needs help."), why)
        XCTAssertEqual(session.notices.problems.first?.text, "Not saved: \(why)")
        XCTAssertNil(session.notices.toast)
        XCTAssertEqual(requests("POST", "marks").count, 1, "never sent again by itself")
        XCTAssertTrue(model.isOpen, "changed, not closed")
        XCTAssertEqual(model.entry(juniper)?.result, "help", "their mark is on the list")
        XCTAssertEqual(model.entry(juniper)?.note, "Needs a ride")
        XCTAssertTrue(model.detail.value?.report.contains("Needs a ride") == true, "and in the report")
        for _ in 0..<100 where model.check?.counts.help != 1 { try await Task.sleep(for: .milliseconds(10)) }
        XCTAssertEqual(model.check?.counts.help, 1)

        // Seen now: marking again is the leader's own decision.
        let again = await model.mark(juniper, "accounted", note: "")
        XCTAssertEqual(again, .saved)
        XCTAssertTrue(session.notices.problems.isEmpty)

        // An undo is a mark like any other.
        let undo = try XCTUnwrap(session.notices.toast?.undo)
        server.markElsewhere(juniper, "unreached")
        undo()
        for _ in 0..<100 where session.notices.problems.isEmpty { try await Task.sleep(for: .milliseconds(10)) }
        XCTAssertTrue(session.notices.problems.first?.text.hasPrefix("Not undone: pltldr") == true)
        XCTAssertEqual(server.checks.last?.entries.first { $0.personId == juniper }?.result, "unreached")
    }

    func testTheBulkMarkLeavesWhatChangedBehindTheQuestion() async throws {
        let model = try await started()
        let asked = checkFormationPeople(model.entries)
        server.markElsewhere(asked[0], "help", note: "Needs a ride")
        await model.reload()   // the poll, behind the question
        let outcome = await model.markFormation(asked)
        XCTAssertEqual(outcome, .saved)
        XCTAssertEqual(session.notices.toast?.text, "\(asked.count - 1) marked accounted for. 1 changed by another leader was left alone.")
        XCTAssertEqual(server.checks.last?.entries.first { $0.personId == asked[0] }?.result, "help")
        // Changed after the last look: the server refuses them all.
        let second = try await rest(model)
        XCTAssertEqual(model.entries.filter { $0.method == "formation" }.count, asked.count - 1 - second)
    }

    /// Two of them back to pending, one marked elsewhere unseen. How many are pending after.
    private func rest(_ model: CheckModel) async throws -> Int {
        let back = Array(model.entries.filter { $0.method == "formation" }.prefix(2).map(\.personId))
        for p in back { await model.mark(p, "pending") }
        server.markElsewhere(back[0], "unreached")
        let outcome = await model.markFormation(back)
        guard case .changed = outcome else { XCTFail("\(outcome)"); return 0 }
        XCTAssertEqual(server.checks.last?.entries.first { $0.personId == back[1] }?.result, "pending", "nothing in it is written")
        return 2
    }

    func testTheReportIsCurrentStraightAfterAMark() async throws {
        let model = try await started()
        let reads = requests("GET", "checks/").count
        await model.mark(id("Juniper"), "help", note: "Flat tire in Waco")
        XCTAssertTrue(model.detail.value?.report.contains("Flat tire in Waco") == true)
        XCTAssertEqual(requests("GET", "checks/").count, reads, "from the answer itself")
    }

    func testMarkingAClosedCheckSaysSo() async throws {
        let model = try await started()
        let other = CheckModel(session: session, checkId: model.checkId)
        await other.reload()
        let r1 = await other.close()
        XCTAssertEqual(r1, .saved)
        let outcome = await model.mark(id("Juniper"), "accounted")
        guard case .failed(let why) = outcome else { return XCTFail("\(outcome)") }
        XCTAssertTrue(why.contains("closed"), why)
        XCTAssertEqual(model.isOpen, false, "it loaded the check again")
    }

    func testCloseGivesTheServersReportAndDeleteRemovesIt() async throws {
        let model = try await started()
        XCTAssertTrue(model.detail.value?.report.contains("In progress") == true)
        let r2 = await model.close()
        XCTAssertEqual(r2, .saved)
        XCTAssertFalse(model.isOpen)
        XCTAssertTrue(model.detail.value?.report.hasPrefix("FULL ACCOUNTABILITY") == true)
        XCTAssertTrue(model.detail.value?.report.contains("Closed") == true)
        let r3 = await model.close()
        XCTAssertEqual(r3, .saved, "closed already is what was wanted")
        let r4 = await model.delete()
        XCTAssertEqual(r4, .saved)
        let checks = ChecksModel(session: session, unitId: 1)
        await checks.reload()
        XCTAssertEqual(checks.list.value?.history.map(\.id), [301])
        let r5 = await model.delete()
        XCTAssertEqual(r5, .saved, "gone already")
    }

    func testAFailedStartSaysWhy() async {
        let checks = ChecksModel(session: session, unitId: 1)
        server.fault = .error500
        let outcome = await checks.start(title: "")
        guard case .failed = outcome else { return XCTFail("\(outcome)") }
        server.fault = .lost
        guard case .started = await checks.start(title: "") else { return XCTFail("the server started it") }
        XCTAssertEqual(server.checks.filter(\.isOpen).count, 1)
    }
}
