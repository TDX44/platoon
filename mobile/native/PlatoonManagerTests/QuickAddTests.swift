import PlatoonCore
import XCTest
@testable import PlatoonManager

final class QuickAddTests: DemoTestCase {
    private var model: QuickAddModel!

    override func setUp() async throws {
        try await super.setUp()
        server.quickCooldown = 0
        model = QuickAddModel(store: store)
    }

    private var sent: Int { requests("POST", "quick").count }

    private func read(_ text: String) async {
        model.text = text
        await model.read()?.value
    }

    func testNothingIsBookedUntilItIsSaved() async throws {
        let before = server.events.count
        await read("Fairmount leave tomorrow for 3 days. Nobodyknown has a dental appointment today; Juniper is on a pass")
        XCTAssertEqual(server.events.count, before)
        XCTAssertEqual(requests("POST").last?.body["unit_id"], "1")
        XCTAssertEqual(model.items.count, 3)
        XCTAssertEqual(model.position, "1 of 3")
        XCTAssertEqual(model.current?.person?.last, "Fairmount")

        let draft = AbsenceDraft(proposal: try XCTUnwrap(model.current).proposal, today: store.today)
        let outcome = await store.save(draft, for: id("Fairmount"))
        XCTAssertEqual(outcome, .saved)
        model.saved()
        XCTAssertEqual(server.events.count, before + 1)
        XCTAssertEqual(server.events.last?.toDate, server.day(3))

        // Nobody by that name: the leader says who, or skips.
        XCTAssertNil(model.current?.person)
        XCTAssertEqual(model.left, 2)
        model.choose(shown("Ironwood"))
        XCTAssertEqual(model.current?.person?.last, "Ironwood")
        model.skip()

        // No start date: it has to be chosen.
        let unclear = try XCTUnwrap(model.current).proposal
        XCTAssertFalse(unclear.question.isEmpty)
        XCTAssertEqual(AbsenceDraft(proposal: unclear, today: store.today).problem(today: store.today), "Pick a start date.")
        model.skip()
        XCTAssertTrue(model.isFinished)
        XCTAssertEqual(session.notices.toast?.text, "1 absence saved, 2 skipped.")
    }

    func testOneTapIsOneRequestWhateverHappens() async {
        for (n, fault) in [DemoServer.Fault.offline, .busy, .error500, .badGateway, .lost, .rateLimited].enumerated() {
            model = QuickAddModel(store: store)
            server.fault = fault; server.faultOn = .quick
            await read("Fairmount leave tomorrow")
            XCTAssertEqual(sent, n + 1, fault.rawValue)
            XCTAssertNotNil(model.message, fault.rawValue)
            XCTAssertEqual(model.text, "Fairmount leave tomorrow")
            XCTAssertNil(model.current)
        }
    }

    func testARateLimitIsWaitedOutByTheLeader() async {
        server.quickCooldown = 1.5
        await read("nothing in here")
        XCTAssertNotNil(model.message)
        await read("Fairmount leave tomorrow")
        XCTAssertEqual(sent, 2)
        XCTAssertGreaterThan(model.wait, 0)
        XCTAssertNil(model.read(), "not while it counts")
        for _ in 0..<100 where model.wait > 0 { try? await Task.sleep(for: .milliseconds(50)) }
        XCTAssertEqual(sent, 2, "and it does not send by itself")
        XCTAssertTrue(model.canRead)
    }

    func testDoubleTapAndEmptyTextSendNothingMore() async {
        model.text = "   "
        XCTAssertNil(model.read())
        XCTAssertEqual(model.message, "Type what is happening first.")
        model.text = String(repeating: "x", count: 1001)
        XCTAssertNil(model.read())
        XCTAssertEqual(sent, 0)
        model.text = "Fairmount leave tomorrow"
        let first = model.read()
        XCTAssertNil(model.read())
        await first?.value
        XCTAssertEqual(sent, 1)
    }

    func testA404HidesTheFeature() async {
        XCTAssertTrue(session.offersQuickAdd)
        server.offersQuickAdd = false
        await read("Fairmount leave tomorrow")
        XCTAssertFalse(session.offersQuickAdd)
        XCTAssertTrue(model.isGone)
        XCTAssertEqual(model.text, "Fairmount leave tomorrow")
        XCTAssertFalse(model.canRead)
    }

    func testNotOfferedWithoutTheFlag() async {
        let other = Demo(.company, defaults: Demo.freshDefaults("quick.invalid"))
        other.server.offersQuickAdd = false
        await other.session.start()
        XCTAssertFalse(other.session.offersQuickAdd)
    }
}

final class SignedOutTests: DemoTestCase {
    /// A save that ends after the leader has signed out says nothing to the next.
    func testALateFailureIsNotSaidToTheNextAccount() async {
        let gate = Gate()
        server.onArrival = { if $0.isWrite, $0.path.contains("personnel") { await gate.hold() } }
        server.fault = .error500
        guard case .started(let task) = store.markPresent(id("Juniper")) else { return XCTFail() }
        await gate.untilReached()
        await session.signOut()
        server.fault = nil
        await session.start()
        server.fault = .error500
        gate.open()
        _ = await task.value
        XCTAssertTrue(session.notices.problems.isEmpty)
        XCTAssertNil(session.notices.toast)
    }
}
