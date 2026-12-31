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
        let again = ChecksModel(session: session, unitId: 1)
        guard case .alreadyOpen(let open) = await again.start(title: "") else { return XCTFail("started a second") }
        XCTAssertEqual(open?.id, model.checkId)
        XCTAssertEqual(server.checks.filter(\.isOpen).count, 1)
    }

    // MARK: - A unit's own check beside one above or below it

    func testASquadStartsItsOwnUnderTheCompanys() async throws {
        let company = try await started()
        await company.mark(id("Juniper"), "accounted")
        let squad = ChecksModel(session: session, unitId: 3)
        await squad.reload()
        XCTAssertEqual(squad.current?.id, company.checkId, "the banner on a sub-unit's roster")
        XCTAssertNil(squad.own)
        guard case .started(let own) = await squad.start(title: "Barracks") else { return XCTFail("not started") }
        XCTAssertEqual(own.unitId, 3)
        XCTAssertEqual(own.counts.pending, own.counts.total, "everybody pending, whatever the company has")
        XCTAssertEqual(squad.current?.id, own.id, "its own from now on")
        XCTAssertEqual(squad.list.value?.open.map(\.scope), ["own", "above"])

        // The company's page stays on the company's, whatever is open below.
        let top = ChecksModel(session: session, unitId: 1)
        await top.reload()
        XCTAssertEqual(top.current?.id, company.checkId)
        XCTAssertEqual(top.below.map(\.id), [own.id])

        // Each says the other shares its soldiers, and a mark counts on both.
        let model = CheckModel(session: session, checkId: own.id)
        await model.reload()
        XCTAssertEqual(model.alsoOpen.map(\.unitId), [1])
        await company.reload()
        XCTAssertEqual(company.alsoOpen, [CheckLink(id: own.id, unitId: 3, unitName: "1st Squad", title: "Barracks")])
        await model.mark(id("Greystone"), "accounted", method: "phone")
        await company.reload()
        XCTAssertEqual(company.entry(id("Greystone"))?.method, "phone")
        _ = await model.close()
        await company.reload()
        XCTAssertEqual(company.alsoOpen, [])
    }

    func testACheckBelowIsNeverTheUnitsOwn() async throws {
        let squad = try await started(3)
        let company = ChecksModel(session: session, unitId: 1)
        await company.reload()
        XCTAssertNil(company.current, "it covers only a part")
        XCTAssertEqual(company.below.map(\.id), [squad.checkId])
        // Beside it, not under it.
        let other = ChecksModel(session: session, unitId: 5)
        await other.reload()
        XCTAssertNil(other.current)
        XCTAssertTrue(other.below.isEmpty)
        guard case .started = await company.start(title: "") else { return XCTFail("not started") }
        XCTAssertEqual(company.current?.unitId, 1)
    }

    /// Only a check on this very unit was started by a Start whose answer was lost.
    func testALostStartNeverTakesOneAboveOrBelowForItsOwn() async throws {
        let company = try await started()
        _ = try await started(3)
        let platoon = ChecksModel(session: session, unitId: 2)
        server.fault = .badGateway   // no answer, and nothing started
        guard case .failed(let why) = await platoon.start(title: "") else { return XCTFail("another unit's check") }
        XCTAssertTrue(why.contains("no check was started"), why)
        XCTAssertEqual(platoon.current?.id, company.checkId)
        server.fault = .lost
        guard case .started(let own) = await platoon.start(title: "") else { return XCTFail("the server started it") }
        XCTAssertEqual(own.unitId, 2)
        XCTAssertEqual(requests("POST", "checks").count, 4, "one each")
    }

    func testAStartWhoseListCantBeLoadedIsStillOpen() async throws {
        let squad = ChecksModel(session: session, unitId: 3)
        await squad.reload()
        server.beforeReply = { [server] in if $0.method == "POST" { server.fault = .error500; server.faultOn = .reads } }
        guard case .started(let own) = await squad.start(title: "") else { return XCTFail("not started") }
        XCTAssertEqual(squad.current?.id, own.id)
    }

    /// The server as it is before units can each have their own.
    func testTheOldServerStillWorks() async throws {
        server.checksPerUnit = false
        let company = try await started()
        XCTAssertEqual(company.alsoOpen, [])
        let squad = ChecksModel(session: session, unitId: 3)
        await squad.reload()
        XCTAssertNil(squad.list.value?.open.first?.scope)
        XCTAssertEqual(squad.current?.id, company.checkId)
        XCTAssertNil(squad.own)
        guard case .failed(let why) = await squad.start(title: "") else { return XCTFail("the server refuses it") }
        XCTAssertEqual(why, "Holiday block leave is already open for Demo Company and covers the same soldiers.")
        _ = await company.close()
        let own = try await started(3)
        let top = ChecksModel(session: session, unitId: 1)
        await top.reload()
        XCTAssertNil(top.current)
        XCTAssertEqual(top.below.map(\.id), [own.checkId])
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
        XCTAssertTrue(session.notices.problems.first?.text.hasSuffix("was not undone: another leader has changed it since.") == true)
        XCTAssertEqual(server.checks.last?.entries.first { $0.personId == juniper }?.result, "unreached")
    }

    /// The result is the same and this phone has not loaded it yet: only the server
    /// can tell that the mark is not this leader's any more.
    func testAnUndoLeavesAnotherLeadersNoteOrMethod() async throws {
        let model = try await started()
        for (last, method, note) in [("Juniper", "phone", "Landed in Dallas"), ("Yarrow", "text", "")] {
            await model.mark(id(last), "accounted", method: "phone")
            let undo = try XCTUnwrap(session.notices.toast?.undo)
            server.markElsewhere(id(last), "accounted", method: method, note: note)
            undo()
            for _ in 0..<100 where session.notices.problems.isEmpty { try await Task.sleep(for: .milliseconds(10)) }
            XCTAssertTrue(session.notices.problems.first?.text.hasSuffix("was not undone: another leader has changed it since.") == true)
            let now = server.checks.last?.entries.first { $0.personId == id(last) }
            XCTAssertEqual(now?.result, "accounted")
            XCTAssertEqual(now?.method, method)
            XCTAssertEqual(now?.note, note)
            XCTAssertEqual(now?.markedBy, "pltldr")
            XCTAssertEqual(model.entry(id(last))?.markedBy, "pltldr", "and it is on the list")
            session.notices.resolve(id(last))
        }
        XCTAssertEqual(requests("POST", "marks").count, 4, "refused once each, and not sent again")
        let sent = try requests("POST", "marks").map { try JSONDecoder().decode(CheckMarks.self, from: XCTUnwrap($0.raw)).marks[0] }
        XCTAssertEqual(sent.map(\.seenMarkedBy), [nil, "demo", nil, "demo"], "only an undo says whose mark it was")
        XCTAssertEqual(sent.map { $0.seenMarkedAt == nil }, [true, false, true, false])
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

    // MARK: - Loads that began before a write was answered

    func testAnOlderLoadNeverLandsOnASavedMark() async throws {
        let model = try await started()
        let juniper = id("Juniper")
        // The poll has its answer from before the mark, and is slow to arrive.
        let gate = Gate()
        server.beforeReply = { if $0.method == "GET" { await gate.hold() } }
        let reads = requests("GET", "checks/").count
        let poll = Task { await model.reload() }
        await gate.untilReached()
        let outcome = await model.mark(juniper, "help", note: "Flat tire in Waco")
        XCTAssertEqual(outcome, .saved)
        XCTAssertTrue(model.detail.isLoading, "the poll is still out")
        gate.open()
        let landed = await poll.value
        XCTAssertTrue(landed, "it asked again, so a pull still ends on fresh data")
        XCTAssertEqual(requests("GET", "checks/").count, reads + 2)
        XCTAssertEqual(model.entry(juniper)?.result, "help")
        XCTAssertEqual(model.check?.counts.help, 1)
        XCTAssertTrue(model.detail.value?.report.contains("Flat tire in Waco") == true)
        XCTAssertFalse(model.detail.isLoading)
        XCTAssertFalse(model.detail.isBehind(session))
        XCTAssertNil(model.detail.error)
    }

    func testAnOlderLoadNeverReopensAClosedCheck() async throws {
        let model = try await started()
        let gate = Gate()
        server.beforeReply = { if $0.method == "GET" { await gate.hold() } }
        let poll = Task { await model.reload() }
        await gate.untilReached()
        let outcome = await model.close()
        XCTAssertEqual(outcome, .saved)
        gate.open()
        _ = await poll.value
        XCTAssertFalse(model.isOpen)
        XCTAssertTrue(model.detail.value?.report.contains("Closed") == true)
        XCTAssertFalse(model.detail.isLoading)
    }

    /// The asked-again load can fail too: the mark stays and the spinner ends.
    func testAnOlderLoadThatThenFailsLeavesTheMark() async throws {
        let model = try await started()
        let juniper = id("Juniper")
        let gate = Gate()
        server.beforeReply = { if $0.method == "GET" { await gate.hold() } }
        let poll = Task { await model.reload() }
        await gate.untilReached()
        await model.mark(juniper, "accounted")
        server.fault = .error500
        server.faultOn = .reads
        gate.open()
        let landed = await poll.value
        XCTAssertFalse(landed)
        XCTAssertEqual(model.entry(juniper)?.result, "accounted")
        XCTAssertFalse(model.detail.isLoading)
        XCTAssertNotNil(model.detail.error)
        XCTAssertTrue(model.detail.isBehind(session))
    }

    /// Looking up a lost answer is a load as well: another soldier's mark may be
    /// saved while it is out.
    func testLookingUpALostAnswerKeepsAMarkSavedMeanwhile() async throws {
        let model = try await started()
        let (juniper, yarrow) = (id("Juniper"), id("Yarrow"))
        let gate = Gate()
        server.beforeReply = { if $0.method == "GET" { await gate.hold() } }
        server.fault = .lost
        let first = Task { await model.mark(juniper, "accounted") }
        await gate.untilReached()
        server.fault = nil
        let second = await model.mark(yarrow, "help", note: "Needs a ride")
        XCTAssertEqual(second, .saved)
        gate.open()
        let outcome = await first.value
        XCTAssertEqual(outcome, .saved)
        XCTAssertEqual(model.entry(juniper)?.result, "accounted")
        XCTAssertEqual(model.entry(yarrow)?.result, "help")
        XCTAssertEqual(model.check?.counts.accountedFor, 2)
    }

    // MARK: - More marks than one request takes

    private func batched(_ size: Int) async throws -> (CheckModel, [Int]) {
        let first = try await started()
        let model = CheckModel(session: session, checkId: first.checkId, batchSize: size)
        await model.reload()
        let asked = checkFormationPeople(model.entries)
        XCTAssertEqual(asked.count, 9)
        return (model, asked)
    }

    /// `fault` for the batch with this number, counted from 1.
    private func fail(_ number: Int, _ fault: DemoServer.Fault) {
        var sent = 0
        server.onArrival = { [server] request in
            guard request.isWrite else { return }
            sent += 1
            server.fault = sent == number ? fault : nil
        }
    }

    func testALostAnswerOnTheFirstBatchDoesNotStopTheRest() async throws {
        let (model, asked) = try await batched(4)
        fail(1, .lost)
        let outcome = await model.markFormation(asked)
        XCTAssertEqual(outcome, .saved)
        XCTAssertEqual(requests("POST", "marks").count, 3, "4, 4 and 1")
        XCTAssertEqual(server.checks.last?.entries.filter { $0.method == "formation" }.count, 9)
        XCTAssertEqual(session.notices.toast?.text, "9 marked accounted for.")
    }

    func testABatchThatWasNotSavedSaysHowManyAreLeft() async throws {
        let (model, asked) = try await batched(4)
        fail(2, .badGateway)   // no answer, and nothing saved
        let outcome = await model.markFormation(asked)
        XCTAssertEqual(outcome, .failed("The connection dropped and 5 of 9 marks were not saved. Try again."),
                       "the second batch, and the third that was never sent")
        XCTAssertEqual(requests("POST", "marks").count, 2)
        XCTAssertEqual(server.checks.last?.entries.filter { $0.method == "formation" }.count, 4)
        XCTAssertEqual(checkFormationPeople(model.entries).count, 5, "the list agrees")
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
