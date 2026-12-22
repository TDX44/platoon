import PlatoonCore
import XCTest
@testable import PlatoonManager

final class ReportModelTests: DemoTestCase {
    private var model: ReportModel!

    override func setUp() async throws {
        try await super.setUp()
        model = ReportModel(store: store)
    }

    private var posts: [DemoServer.Request] { requests("POST", "/api/reports") }

    private func markEveryone() {
        for i in server.people.indices { server.people[i].presentDate = session.today }
    }

    /// Until the text on screen is saved, or will not be.
    private func saved(_ model: ReportModel) async {
        for _ in 0..<400 where model.saved == .saving { try? await Task.sleep(for: .milliseconds(5)) }
    }

    func testTheTextIsTheWebsitesForThisRoster() async {
        markEveryone()
        await model.prepare()
        XCTAssertEqual(model.phase, .ready)
        let tree = UnitTree(server.units)
        // reportContext(): the unit's name, its date, its children in name order.
        let context = ReportContext(unitName: "Demo Company", dateLabel: reportDateLabel(day: server.today), today: server.today, groups: [
            ReportGroup(name: "1st Platoon", ids: [2, 3, 4]), ReportGroup(name: "2nd Platoon", ids: [5]),
            ReportGroup(name: "3rd Platoon", ids: [7]), ReportGroup(name: "Headquarters Section", ids: [6])])
        XCTAssertEqual(ReportContext(tree: tree, unitId: 1, unitName: "Demo Company", today: server.today), context)
        XCTAssertEqual(model.text, buildReport(server.people, options: ReportOptions(), context: context))
        model.options.format = .strength
        XCTAssertTrue(model.text.contains("TOTAL: 24 Assigned"))
        await saved(model)
    }

    func testItWaitsForSavesAndReadsTheRosterAfterThem() async {
        markEveryone()
        server.people[server.people.firstIndex { $0.last == "Juniper" }!].presentDate = ""
        await store.refresh()
        let gate = Gate()
        server.onArrival = { if $0.method == "PUT" { await gate.hold() } }
        // From another unit's roster, which this one cannot see.
        let squad = session.roster(for: 3)
        await squad.refresh()
        guard case .started = squad.markPresent(id("Juniper")) else { return XCTFail() }
        await gate.untilReached()
        let preparing = Task { await model.prepare() }
        try? await Task.sleep(for: .milliseconds(150))
        XCTAssertEqual(model.phase, .preparing)
        gate.open()
        await preparing.value
        XCTAssertEqual(model.phase, .ready, "Juniper is accounted for")
        await saved(model)
    }

    func testAnOldRosterIsNeverUsedQuietly() async {
        markEveryone()
        await store.refresh()
        server.fault = .offline
        server.faultOn = .reads
        await model.prepare()
        guard case .stale = model.phase else { return XCTFail("\(model.phase)") }
        XCTAssertNotNil(model.oldRosterDate)
        XCTAssertTrue(posts.isEmpty)
        model.goOn()
        XCTAssertEqual(model.phase, .ready)
        XCTAssertTrue(model.isOld)
        await saved(model)
        // Trying again, and it works.
        server.fault = nil
        await model.prepare()
        XCTAssertEqual(model.phase, .ready)
        XCTAssertFalse(model.isOld)

        // No roster at all: nothing to go on with.
        server.fault = .offline
        let never = ReportModel(store: session.roster(for: 5))
        await never.prepare()
        XCTAssertNil(never.oldRosterDate)
        never.goOn()
        guard case .stale = never.phase else { return XCTFail("\(never.phase)") }
    }

    func testUnaccountedIsAChoice() async {
        await model.prepare()
        guard case .unaccounted(let people) = model.phase else { return XCTFail("\(model.phase)") }
        XCTAssertEqual(people.map(\.last).first, "Brandt-Example", "by rank, and those who skip formation too")
        XCTAssertEqual(people.count, 7)
        XCTAssertTrue(posts.isEmpty, "nothing is made before the choice")
        model.includeUnaccounted()
        XCTAssertEqual(model.phase, .ready)
        XCTAssertTrue(model.text.contains("UNACCOUNTED 7"))
        await saved(model)
        XCTAssertEqual(posts.count, 1)
    }

    func testARosterThatMovedOnIsSaid() async {
        markEveryone()
        await model.prepare()
        await saved(model)
        XCTAssertFalse(model.hasChanged)
        let before = model.text
        server.book(id("Juniper"), "leave", from: store.today, to: server.day(3))
        await store.refresh()
        XCTAssertTrue(model.hasChanged)
        XCTAssertEqual(model.text, before, "it is not rewritten under the leader")
        await model.prepare()
        XCTAssertFalse(model.hasChanged)
        XCTAssertNotEqual(model.text, before)
        await saved(model)
    }

    // MARK: - History

    private func ready(_ model: ReportModel) async {
        await model.prepare()
        model.includeUnaccounted()
        XCTAssertEqual(model.phase, .ready)
        await saved(model)
    }

    func testOneTextIsSavedOnceADay() async {
        await ready(model)
        XCTAssertEqual(model.saved, .saved)
        XCTAssertEqual(posts.first?.body, ["unit_id": "1", "unit_name": "Demo Company", "text": model.text])
        model.copy()
        XCTAssertEqual(UIPasteboard.general.string, model.text)
        model.shared()
        await ready(ReportModel(store: store))
        XCTAssertEqual(posts.count, 1)

        // Another format is another text; it is saved when it is used.
        model.options.format = .strength
        XCTAssertEqual(model.saved, .notSaved)
        model.shared()
        await saved(model)
        XCTAssertEqual(posts.count, 2)
        XCTAssertEqual(server.reports.last?.text, model.text)
    }

    func testRememberedAcrossLaunchesPerAccount() async {
        let defaults = Demo.freshDefaults("demo.invalid.launches")
        let clock = clock!
        func launch(account: Int) async -> (Demo, ReportModel) {
            let demo = Demo(.company, defaults: defaults, account: account, clock: { clock.now })
            await demo.session.start()
            return (demo, ReportModel(store: demo.session.roster(for: 1)))
        }
        func posts(_ demo: Demo) -> Int { demo.server.log.filter { $0.line == "POST /api/reports" }.count }

        let (first, one) = await launch(account: 1)
        one.options = ReportOptions(format: .strength, splitLeavePass: true)
        await ready(one)
        XCTAssertEqual(posts(first), 1)

        let (second, again) = await launch(account: 1)
        XCTAssertEqual(again.options, ReportOptions(format: .strength, splitLeavePass: true))
        await ready(again)
        XCTAssertEqual(again.saved, .saved)
        XCTAssertEqual(posts(second), 0)

        let (third, other) = await launch(account: 2)
        XCTAssertEqual(other.options, ReportOptions(), "somebody else's choice is not theirs")
        other.options = one.options
        await ready(other)
        XCTAssertEqual(posts(third), 1)
    }

    func testAFailedSaveShowsAndNeverBlocksCopying() async {
        server.fault = .error500
        await ready(model)
        guard case .failed = model.saved else { return XCTFail("\(model.saved)") }
        XCTAssertEqual(session.notices.problems.count, 1, "no report screen is open to say it")
        server.fault = nil
        model.copy()
        XCTAssertEqual(UIPasteboard.general.string, model.text)
        await saved(model)
        XCTAssertEqual(model.saved, .saved, "copying tries again")
        XCTAssertTrue(session.notices.problems.isEmpty)
        XCTAssertEqual(server.reports.filter { $0.text == model.text }.count, 1)
    }

    func testAnUnknownOutcomeIsOnlySentAgainByTheLeader() async {
        server.fault = .lost
        await ready(model)
        XCTAssertEqual(model.saved, .unsure)
        server.fault = nil
        model.copy()
        model.shared()
        await ready(ReportModel(store: store))
        XCTAssertEqual(posts.count, 1)
        XCTAssertEqual(model.saved, .unsure)
        model.saveAgain()
        await saved(model)
        XCTAssertEqual(model.saved, .saved)
        XCTAssertEqual(posts.count, 2)
    }

    func testTheListIsTheUnitsAndBelowNewestFirst() async throws {
        await ready(model)
        let company = try await session.reports.list(unitId: 1)
        XCTAssertEqual(company.map(\.id), [504, 503, 502, 501])
        XCTAssertTrue(company.allSatisfy { $0.text.isEmpty })
        XCTAssertEqual(String(company[0].createdAt.prefix(10)), server.today, "the organization's day")
        let platoon = try await session.reports.list(unitId: 5)
        XCTAssertEqual(platoon.map(\.id), [502])
        let one = try await session.reports.report(504)
        XCTAssertEqual(one.text, model.text)
    }
}
