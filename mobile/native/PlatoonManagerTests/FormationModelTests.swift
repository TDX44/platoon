import PlatoonCore
import XCTest
@testable import PlatoonManager

@MainActor
class FormationTestCase: DemoTestCase {
    var model: FormationModel!
    /// Seconds since launch; each answer below is a second after the last.
    private var uptime: TimeInterval = 100

    override func setUp() async throws {
        try await super.setUp()
        model = FormationModel(store: store, uptime: { [unowned self] in uptime })
        await model.start()
        uptime += 1
    }

    var card: String? { model.current?.last }

    func tap(_ action: () -> Void) {
        action()
        uptime += 1
    }

    /// The second tap of a double tap.
    func doubleTap(_ action: () -> Void) {
        action()
        uptime += 0.1
        action()
        uptime += 1
    }

    /// Answers "present" until this soldier's card is up.
    func present(until last: String, file: StaticString = #filePath, line: UInt = #line) {
        for _ in 0..<40 where card != last { tap(model.present) }
        XCTAssertEqual(card, last, file: file, line: line)
    }

    func book(_ status: String) {
        tap(model.notHere)
        tap { model.pick(status) }
    }

    /// Until every answer is settled and the roster it asked for is in.
    func answered() async {
        for _ in 0..<400 where !model.pending.isEmpty || model.busy != nil { try? await Task.sleep(for: .milliseconds(5)) }
        XCTAssertTrue(model.pending.isEmpty)
        await settle()
    }

    /// Everyone to be asked in the demo company, in the order they stand.
    static let queue = ["Fairmount", "Greystone", "Juniper", "Larkspur", "Ravenscroft-Featherstonehaugh", "Underhill"]
}

final class FormationQueueTests: FormationTestCase {
    func testOrderAndWhoIsNotAsked() {
        XCTAssertEqual(model.phase, .asking)
        XCTAssertEqual(model.run.ids.compactMap { store.person($0)?.last }, Self.queue)
        XCTAssertFalse(model.known.isEmpty)
        XCTAssertTrue(model.known.allSatisfy { $0.status != "present" })
        XCTAssertFalse(model.run.ids.contains(id("Brandt-Example")), "doesn't attend formation")
    }

    func testAStaleRosterStartsNothing() async {
        server.fault = .offline
        server.faultOn = .reads
        let other = FormationModel(store: store)
        await other.start()
        guard case .failed(let why) = other.phase else { return XCTFail("\(other.phase)") }
        XCTAssertFalse(why.isEmpty)
        XCTAssertNil(other.current)
        server.fault = nil
        await other.start()
        XCTAssertEqual(other.phase, .asking)
    }

    func testNobodyToAskGoesStraightToTheEnd() async {
        for i in server.people.indices { server.people[i].presentDate = store.today }
        await model.start()
        XCTAssertEqual(model.phase, .finished)
        XCTAssertTrue(model.isComplete)
        XCTAssertTrue(model.run.ids.isEmpty)
    }

    func testAnAnswerShowsAtOnceAndTheNextCardDoesNotWait() async {
        let gate = Gate()
        server.onArrival = { if $0.isWrite { await gate.hold() } }
        tap(model.present)
        XCTAssertEqual(card, "Greystone")
        XCTAssertTrue(isPresentToday(shown("Fairmount"), today: store.today))
        XCTAssertEqual(server.person(named: "Fairmount").presentDate, "")
        present(until: "Underhill")
        tap(model.present)
        XCTAssertEqual(model.phase, .finished)
        XCTAssertFalse(model.isComplete, "one is still being saved")
        XCTAssertGreaterThan(model.tally.saving, 0)
        await gate.untilReached()
        XCTAssertFalse(model.isComplete)
        gate.open()
        await answered()
        XCTAssertTrue(model.isComplete)
        XCTAssertEqual(model.tally.saving, 0)
        XCTAssertEqual(requests("PUT").count, Self.queue.count)
        XCTAssertTrue(requests("PUT").allSatisfy { $0.body["only_if_unaccounted"] == "true" })
        XCTAssertNil(session.notices.toast, "no confirmation piles up behind the cards")
    }

    func testTheTallyAddsUp() async {
        tap(model.present)
        await answered()
        let t = model.tally
        XCTAssertEqual([t.present, t.away, t.unaccounted, t.saving], [8 + 1, 8, 5, 0], "Yarrow is marked and in no count")
        XCTAssertEqual(t.assigned, server.people.filter { !$0.noFormation }.count)
    }

    func testBackAsksThePreviousSoldierAgain() async {
        tap(model.back)
        XCTAssertEqual(card, "Fairmount", "nobody before the first")
        tap(model.present)
        await answered()
        tap(model.back)
        XCTAssertEqual(card, "Fairmount")
        XCTAssertEqual(formationNow(model.current!, today: model.day), "Now: Present")
        book("late")
        XCTAssertEqual(card, "Greystone")
        await answered()
        XCTAssertEqual(server.person(named: "Fairmount").status, "late")
        // From the finish screen too: the last answer can be the wrong one.
        present(until: "Underhill")
        tap(model.present)
        await answered()
        tap(model.back)
        XCTAssertEqual(card, "Underhill")
        tap(model.present)
        XCTAssertEqual(model.phase, .finished, "marked already: nothing to send")
        XCTAssertEqual(requests("PUT").filter { $0.path.hasSuffix("/\(id("Underhill"))") }.count, 1)
    }

    func testTheStepsGoBackOneAtATime() {
        tap(model.notHere)
        tap { model.pick("excused") }
        XCTAssertEqual(model.step, .reason("excused"))
        tap(model.back)
        XCTAssertEqual(model.step, .why)
        tap { model.pick("leave") }
        XCTAssertEqual(model.step, .until("leave"))
        tap(model.back)
        tap(model.back)
        XCTAssertEqual(model.step, .card)
        XCTAssertEqual(card, "Fairmount")
        XCTAssertTrue(requests("POST", "schedule").isEmpty)
    }

    func testBookingsSendWhatTheWebsiteSends() async {
        book("late")
        tap(model.notHere); tap { model.pick("leave") }; tap { model.pickEnd(self.server.day(9)) }
        tap(model.notHere); tap { model.pick("excused") }; tap { model.pickReason(" Sick call ") }
        tap(model.notHere); tap { model.pick("tdy") }; tap { model.pickEnd("") }
        tap(model.notHere); tap { model.pick("other") }; tap { model.pickReason("") }
        book("ftr")
        XCTAssertEqual(model.phase, .finished)
        await answered()
        XCTAssertTrue(model.isComplete)
        let sent = requests("POST", "schedule").map(\.body).sorted { $0["status"]! < $1["status"]! }
        XCTAssertEqual(sent.map { $0["status"] }, ["excused", "ftr", "late", "leave", "other", "tdy"])
        XCTAssertEqual(sent.map { $0["notes"] }, ["Sick call", "", "", "", "", ""])
        XCTAssertTrue(sent.allSatisfy { $0["from_date"] == store.today })
        XCTAssertEqual(sent.map { $0["to_date"] }, [store.today, store.today, store.today, server.day(9), store.today, store.today])
        XCTAssertEqual(server.person(named: "Greystone").toDate, server.day(9))
    }

    func testADoubleTapAnswersOneSoldier() async {
        doubleTap(model.present)
        XCTAssertEqual(card, "Greystone")
        doubleTap(model.notHere)
        XCTAssertEqual(model.step, .why)
        doubleTap { model.pick("late") }
        XCTAssertEqual(card, "Juniper")
        XCTAssertEqual(model.step, .card)
        await answered()
        XCTAssertEqual(requests("PUT").count + requests("POST", "schedule").count, 2)
    }

    func testComingBackKeepsThePlaceAndSkipsWhoLeft() async {
        tap(model.present)
        await answered()
        server.people.removeAll { $0.last == "Greystone" }
        await store.refresh()   // what returning to the app does
        model.rosterChanged()
        XCTAssertEqual(model.phase, .asking)
        XCTAssertEqual(card, "Juniper")
        XCTAssertEqual(model.run.ids.count, Self.queue.count - 1)
    }

    func testANewDutyDayStartsFromAFreshRoster() async {
        tap(model.present)
        tap(model.notHere)
        await answered()
        clock.now = clock.now.addingTimeInterval(24 * 3600)
        let reads = requests("GET", "/api/personnel").count
        tap { model.pick("late") }   // too late: it is another day
        XCTAssertEqual(model.phase, .loading)
        for _ in 0..<400 where model.phase == .loading { try? await Task.sleep(for: .milliseconds(5)) }
        XCTAssertTrue(requests("POST", "schedule").isEmpty)
        XCTAssertGreaterThan(requests("GET", "/api/personnel").count, reads)
        XCTAssertEqual(model.day, session.today)
        XCTAssertTrue(model.run.ids.contains(id("Fairmount")), "yesterday's mark no longer counts")
        XCTAssertTrue(model.note?.contains("new duty day") == true)
        XCTAssertEqual(model.step, .card)
    }

    func testTheFinishScreenDoesNotOutliveTheDay() async {
        present(until: "Underhill"); tap(model.present)
        await answered()
        XCTAssertTrue(model.isComplete)
        clock.now = clock.now.addingTimeInterval(24 * 3600)
        session.tick()
        await model.dayChanged()?.value
        XCTAssertEqual(model.phase, .asking)
        XCTAssertFalse(model.isComplete)
    }
}

final class FormationFailureTests: FormationTestCase {
    func testAFailedMarkIsAskedAgainAtTheEnd() async {
        for fault in [DemoServer.Fault.offline, .error500, .busy] {
            server.people.indices.forEach { if Self.queue.contains(server.people[$0].last) { server.people[$0].presentDate = "" } }
            server.fault = nil
            await model.start()
            tap {}
            server.fault = fault
            tap(model.present)
            XCTAssertEqual(card, "Greystone", "it does not wait to find out")
            await answered()
            XCTAssertEqual(card, "Greystone")
            XCTAssertEqual(model.comingBack.map(\.last), ["Fairmount"])
            XCTAssertTrue(isUnaccounted(shown("Fairmount"), today: store.today))
            server.fault = nil
            for _ in 0..<5 { tap(model.present) }
            XCTAssertEqual(card, "Fairmount", fault.rawValue)
            XCTAssertNotNil(model.problems[id("Fairmount")])
            tap(model.present)
            XCTAssertEqual(model.phase, .finished)
            await answered()
            XCTAssertTrue(model.isComplete, fault.rawValue)
            XCTAssertTrue(session.notices.problems.isEmpty)
        }
    }

    func testAFailureAfterTheLastCardIsOnTheFinishScreen() async {
        present(until: "Underhill")
        await answered()
        server.fault = .error500
        tap(model.present)
        XCTAssertEqual(model.phase, .finished)
        XCTAssertFalse(model.isComplete)
        await answered()
        XCTAssertEqual(model.phase, .finished, "it does not jump away under the thumb")
        XCTAssertFalse(model.isComplete)
        XCTAssertEqual(model.tally.unaccounted, 1)
        XCTAssertEqual(model.unanswered.map(\.last), ["Underhill"])
        XCTAssertNotNil(model.problems[id("Underhill")])
        server.fault = nil
        tap { model.ask(model.unanswered) }
        XCTAssertEqual(card, "Underhill")
        tap(model.present)
        await answered()
        XCTAssertTrue(model.isComplete)
    }

    func testARefusedMarkComesBackSayingWhatIsOnTheBooks() async {
        // Another leader books leave this queue has not seen.
        let leave = server.book(id("Fairmount"), "leave", from: store.today, to: server.day(14))
        tap(model.present)
        await answered()
        present(until: "Fairmount")
        let now = formationNow(model.current!, today: model.day)
        XCTAssertEqual(now, "Now: Leave, \(formatDateShort(store.today)) – \(formatDateShort(server.day(14)))")
        XCTAssertEqual(server.event(leave.id)?.state, "active")

        // The card says so now, and Present names the absence it ends.
        await answered()
        tap(model.present)
        XCTAssertNil(model.question)
        XCTAssertEqual(model.phase, .finished)
        await answered()
        let body = requests("PUT").last?.body
        XCTAssertEqual([body?["seen_status"], body?["seen_to_date"]], ["leave", server.day(14)])
        XCTAssertEqual(server.event(leave.id)?.state, "completed")
        XCTAssertTrue(model.isComplete)
    }

    func testKeepingThemAsTheyAreSettlesARefusal() async {
        server.book(id("Fairmount"), "leave", from: store.today, to: server.day(14))
        tap(model.present)
        await answered()
        present(until: "Fairmount")
        await answered()
        let writes = requests("PUT").count
        tap(model.keep)
        XCTAssertEqual(model.phase, .finished)
        await answered()
        XCTAssertTrue(model.isComplete)
        XCTAssertTrue(session.notices.problems.isEmpty)
        XCTAssertEqual(requests("PUT").count, writes)
        XCTAssertEqual(server.person(named: "Fairmount").status, "leave")
    }

    func testAnUnknownOutcomeIsLookedUpAndNeverSentAgain() async {
        // The server had it: the roster says so, and that settles it.
        server.fault = .lost
        tap(model.present)
        await answered()
        XCTAssertNil(model.problems[id("Fairmount")])
        XCTAssertTrue(model.comingBack.isEmpty)
        XCTAssertTrue(session.notices.problems.isEmpty)

        // Nobody can say: they are asked again.
        server.faultOn = .all
        server.fault = .badGateway
        tap(model.present)
        await answered()
        XCTAssertEqual(model.comingBack.map(\.last), ["Greystone"])
        XCTAssertEqual(requests("PUT").count, 2, "each sent once")
        XCTAssertFalse(model.isComplete)
    }

    func testABookingThatFailsComesBack() async {
        server.fault = .error500
        book("late")
        XCTAssertEqual(card, "Greystone")
        await answered()
        XCTAssertEqual(model.comingBack.map(\.last), ["Fairmount"])
        XCTAssertTrue(isUnaccounted(shown("Fairmount"), today: store.today))
        XCTAssertTrue(model.problems[id("Fairmount")]?.contains("Late") == true)
        XCTAssertEqual(session.notices.problems.map(\.personId), [id("Fairmount")], "the roster says it too, after Exit")
    }

    func testABookingWithAnUnknownOutcome() async {
        server.fault = .lost
        book("late")
        await answered()
        XCTAssertNil(model.problems[id("Fairmount")], "the refreshed roster has it")
        XCTAssertEqual(shown("Fairmount").status, "late")

        server.faultOn = .patchy   // reads work, and the write never got there
        server.fault = nil
        server.onArrival = { [server] in if $0.isWrite { server.fault = .badGateway; server.faultOn = .writes } }
        book("late")
        await answered()
        XCTAssertEqual(model.comingBack.map(\.last), ["Greystone"])
        XCTAssertEqual(requests("POST", "schedule").count, 2)
    }

    func testABookingOverAnAbsenceBookedMeanwhileAsks() async {
        let leave = server.book(id("Fairmount"), "leave", from: store.today, to: server.day(14))
        book("late")
        await answered()
        XCTAssertTrue(requests("POST", "schedule").isEmpty, "it would have ended the leave")
        present(until: "Fairmount")
        XCTAssertEqual(model.current?.status, "leave")
        book("late")
        for _ in 0..<400 where model.busy != nil { try? await Task.sleep(for: .milliseconds(5)) }
        guard case .replace(let running, let draft, let person)? = model.question else { return XCTFail("no question") }
        XCTAssertEqual(running.id, leave.id)
        XCTAssertEqual(card, "Fairmount", "it waits for the answer")
        model.question = nil
        model.endAndBook(running, draft, person)
        await answered()
        XCTAssertEqual(server.event(leave.id)?.state, "completed")
        XCTAssertEqual(server.person(named: "Fairmount").status, "late")
        XCTAssertEqual(model.phase, .finished)
    }

    func testABookingOverAnAbsenceThatHeldWithoutAnAnswerMovesOn() async {
        server.book(id("Fairmount"), "leave", from: store.today, to: server.day(14))
        await store.refresh()
        book("late")
        for _ in 0..<400 where model.busy != nil { try? await Task.sleep(for: .milliseconds(5)) }
        guard case .replace(let running, let draft, let person)? = model.question else { return XCTFail("no question") }
        model.question = nil
        server.fault = .lost
        model.endAndBook(running, draft, person)
        await answered()
        XCTAssertEqual(server.person(named: "Fairmount").status, "late")
        XCTAssertNil(model.problems[id("Fairmount")])
        XCTAssertEqual(card, "Greystone", "it is saved, so the next soldier is up")
        XCTAssertEqual(model.step, .card)
    }

    func testASoldierBeingSavedCannotBeAnsweredTwice() async {
        let gate = Gate()
        server.onArrival = { if $0.isWrite { await gate.hold() } }
        tap(model.present)
        tap(model.back)
        XCTAssertEqual(card, "Fairmount")
        tap(model.notHere)
        XCTAssertEqual(model.step, .card)
        tap(model.keep)
        XCTAssertEqual(card, "Greystone")
        await gate.untilReached()
        gate.open()
        await answered()
        XCTAssertEqual(requests("PUT").count, 1)
    }

    func testAFailureAfterExitIsSaidOnTheRoster() async {
        server.fault = .error500
        book("late")
        tap(model.present)
        model.close()
        for _ in 0..<400 where session.notices.problems.count < 2 { try? await Task.sleep(for: .milliseconds(5)) }
        XCTAssertEqual(Set(session.notices.problems.map(\.personId)), [id("Fairmount"), id("Greystone")])
    }

    // MARK: - Everyone else, and the finish screen

    private func everyoneIds() -> [Int]? {
        tap(model.askEveryone)
        guard case .everyone(let ids)? = model.question else { return nil }
        model.question = nil
        return ids
    }

    func testEveryoneElsePresent() async throws {
        tap(model.present)
        await answered()
        // Booked since the queue was made: not theirs to mark.
        server.book(id("Juniper"), "leave", from: store.today, to: server.day(3))
        let ids = try XCTUnwrap(everyoneIds())
        XCTAssertEqual(ids.count, 5)
        XCTAssertEqual(requests("PUT").count, 1, "it asks first")
        var now = 0, most = 0
        server.onArrival = { if $0.isWrite { now += 1; most = max(most, now); try? await Task.sleep(for: .milliseconds(20)) } }
        server.beforeReply = { if $0.isWrite { now -= 1 } }
        await model.everyonePresent(ids)?.value
        await answered()
        XCTAssertLessThanOrEqual(most, 4)
        XCTAssertGreaterThan(most, 1)
        XCTAssertEqual(model.phase, .finished)
        XCTAssertEqual(model.note, "4 marked present. 1 already accounted for or newly away; left unchanged.")
        XCTAssertEqual(server.person(named: "Juniper").status, "leave")
        XCTAssertTrue(model.isComplete)
        XCTAssertTrue(session.notices.problems.isEmpty)
    }

    func testEveryoneElseWithSomeFailures() async throws {
        let bad = [id("Greystone"), id("Underhill")]
        server.onArrival = { [server] request in
            guard request.isWrite else { return }
            server.fault = bad.contains { request.path.hasSuffix("/\($0)") } ? .error500 : nil
        }
        let ids = try XCTUnwrap(everyoneIds())
        XCTAssertEqual(ids.count, 6)
        await model.everyonePresent(ids)?.value
        server.onArrival = nil
        server.fault = nil
        XCTAssertEqual(model.phase, .asking)
        XCTAssertEqual(card, "Greystone", "the first one still unaccounted")
        XCTAssertTrue(model.note?.hasPrefix("2 could not be marked present") == true)
        XCTAssertNil(everyoneIds().flatMap { $0.count == 2 ? nil : $0 })
        tap(model.present)
        XCTAssertEqual(card, "Underhill")
        XCTAssertTrue(model.remaining.count == 1)
        XCTAssertNil(everyoneIds(), "one left is one card")
        tap(model.present)
        await answered()
        XCTAssertTrue(model.isComplete)
    }

    func testExitDoesNotStopEveryoneElse() async throws {
        var isOpen = false
        server.onArrival = { if $0.isWrite { while !isOpen { try? await Task.sleep(for: .milliseconds(5)) } } }
        let ids = try XCTUnwrap(everyoneIds())
        let marking = model.everyonePresent(ids)
        for _ in 0..<400 where requests("PUT").count < FormationModel.requestsAtOnce { try? await Task.sleep(for: .milliseconds(5)) }
        XCTAssertEqual(requests("PUT").count, FormationModel.requestsAtOnce, "the others are still waiting")
        model.close()
        isOpen = true
        await marking?.value
        await settle()
        for id in ids { XCTAssertTrue(isPresentToday(store.person(id)!, today: store.today)) }
        XCTAssertEqual(requests("PUT").count, ids.count)
    }

    func testANewDutyDayStopsEveryoneElse() async throws {
        var isOpen = false
        server.onArrival = { if $0.isWrite { while !isOpen { try? await Task.sleep(for: .milliseconds(5)) } } }
        let ids = try XCTUnwrap(everyoneIds())
        let marking = model.everyonePresent(ids)
        for _ in 0..<400 where requests("PUT").count < FormationModel.requestsAtOnce { try? await Task.sleep(for: .milliseconds(5)) }
        clock.now = clock.now.addingTimeInterval(24 * 3600)
        isOpen = true
        await marking?.value
        await settle()
        XCTAssertLessThanOrEqual(requests("PUT").count, FormationModel.requestsAtOnce, "yesterday's yes marks nobody today")
    }

    /// The absence the finish screen is asking about ending.
    private func ending() -> RosterStore.EndAbsencePrompt? {
        if case .end(let prompt)? = model.question { return prompt }
        return nil
    }

    func testActuallyHereEndsTheAbsenceItNames() async throws {
        await model.everyonePresent(try XCTUnwrap(everyoneIds()))?.value
        await answered()
        tap {}
        let before = model.tally
        for last in ["Dunmore", "Hollowell"] {   // leave, and merely late
            let row = shown(last)
            if last == "Dunmore" {
                // Days left on it: this ends it for good, so it asks.
                let sent = requests("PUT").count
                tap { model.actuallyHere(row) }
                XCTAssertEqual(ending()?.person.last, last)
                XCTAssertEqual(requests("PUT").count, sent)
                XCTAssertFalse(model.isSaving(row.id))
                model.question = nil   // Cancel
                XCTAssertEqual(shown(last).status, "leave")
                tap { model.actuallyHere(row) }
                let prompt = try XCTUnwrap(ending())
                model.question = nil
                doubleTap { model.endAndMark(prompt) }
            } else {
                var under = row   // and then the next row, slid under the finger
                doubleTap { model.actuallyHere(under); under = shown("Eastvale") }
            }
            XCTAssertNil(model.question)
            XCTAssertFalse(model.isComplete)
            await answered()
            XCTAssertEqual(requests("PUT").last?.body["seen_status"], row.status)
            XCTAssertFalse(model.known.contains { $0.last == last })
            XCTAssertEqual(shown("Eastvale").status, "tdy")
        }
        XCTAssertEqual(model.tally.present, before.present + 2)
        XCTAssertTrue(model.isComplete)

        // And one that fails is not passed over.
        server.fault = .error500
        tap { model.actuallyHere(shown("Eastvale")) }
        model.endAndMark(try XCTUnwrap(ending()))
        await answered()
        XCTAssertFalse(model.isComplete)
        XCTAssertEqual(model.unanswered.map(\.last), ["Eastvale"])
    }

    /// The rule is the roster's: nothing to ask when today is the last day of it,
    /// or it is about today only.
    func testActuallyHereAsksOnlyWithDaysLeft() async throws {
        await model.everyonePresent(try XCTUnwrap(everyoneIds()))?.value
        await answered()
        tap {}
        for p in model.known {
            let asks = markPresentPlan(p, today: model.day) == .endsAbsence
            tap { model.actuallyHere(p) }
            XCTAssertEqual(ending() != nil, asks, p.last)
            XCTAssertEqual(model.isSaving(p.id), !asks, p.last)
            model.question = nil
            await answered()
        }
        XCTAssertEqual(shown("Marlowe").status, "present", "a pass that ends today")
        XCTAssertEqual(shown("Oakhurst").status, "other", "quarters until the day after tomorrow")
    }

    /// Another leader booked something else while the question was up.
    func testActuallyHereNeverEndsAnAbsenceNobodyAskedAbout() async throws {
        await model.everyonePresent(try XCTUnwrap(everyoneIds()))?.value
        await answered()
        tap {}
        tap { model.actuallyHere(shown("Dunmore")) }
        let prompt = try XCTUnwrap(ending())
        server.book(id("Dunmore"), "tdy", from: server.day(0), to: server.day(5))
        model.endAndMark(prompt)
        await answered()
        XCTAssertEqual(server.person(named: "Dunmore").status, "tdy")
        XCTAssertNotNil(model.problems[id("Dunmore")])
    }
}
