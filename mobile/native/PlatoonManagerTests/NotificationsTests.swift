import PlatoonCore
import XCTest
@testable import PlatoonManager

final class NotificationsTests: DemoTestCase {
    private var model: NotificationsModel!

    override func setUp() async throws {
        try await super.setUp()
        model = NotificationsModel(session: session)
        model.isOpen = true
        await model.reload()
    }

    func testOneSwitchOneKey() async {
        await model.change(.init(digestEnabled: true))?.value
        XCTAssertEqual(requests("PUT").map(\.body), [["digest_enabled": "true"]])
        XCTAssertTrue(server.notifications.digestEnabled)
        XCTAssertNil(model.saveError)
        XCTAssertTrue(model.clockName.contains("America/Chicago"))
    }

    func testQuickChangesEndOnTheLast() async {
        let gate = Gate()
        server.onArrival = { if $0.isWrite { await gate.hold() } }
        let task = model.change(.init(digestEnabled: true))
        await gate.untilReached()
        model.change(.init(digestEnabled: false))
        model.change(.init(digestTime: "05:15"))
        model.change(.init(digestEnabled: true))
        model.change(.init(digestEnabled: false))
        XCTAssertEqual(model.shown?.digestEnabled, false)
        gate.open()
        await task?.value
        XCTAssertFalse(server.notifications.digestEnabled)
        XCTAssertEqual(server.notifications.digestTime, "05:15")
        XCTAssertEqual(requests("PUT").count, 2, "one at a time, the rest together")
        XCTAssertEqual(model.shown, server.notifications)
    }

    func testAFailedSwitchGoesBackAndSaysSo() async {
        for fault in [DemoServer.Fault.offline, .error500, .badGateway] {
            server.fault = fault
            await model.change(.init(accountabilityEnabled: false))?.value
            XCTAssertEqual(model.shown?.accountabilityEnabled, true, fault.rawValue)
            XCTAssertNotNil(model.saveError)
        }
        XCTAssertTrue(session.notices.problems.isEmpty)
        // The screen is closed: it is said where it can be seen.
        model.isOpen = false
        await model.change(.init(accountabilityEnabled: false))?.value
        XCTAssertEqual(session.notices.problems.count, 1)
    }

    func testALostAnswerIsLookedUp() async {
        server.fault = .lost
        await model.change(.init(accountabilityTime: "18:30"))?.value
        XCTAssertNil(model.saveError)
        XCTAssertEqual(model.shown?.accountabilityTime, "18:30")
    }
}
