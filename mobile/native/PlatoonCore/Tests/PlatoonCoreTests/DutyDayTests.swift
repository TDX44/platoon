import XCTest
@testable import PlatoonCore

/// The duty day follows the organization's zone, not the device's
/// (tests/test_timezone.py's rule, from the client side).
final class DutyDayTests: XCTestCase {
    // 2026-03-18 01:30 UTC: still the 17th in Chicago (CDT, UTC-5), the 18th in Berlin.
    let instant = Date(timeIntervalSince1970: 1_773_797_400)

    func testTheOrgZoneDecidesTheDay() {
        XCTAssertEqual(DutyDay(timeZoneIdentifier: "America/Chicago", clock: { [instant] in instant }).today(), "2026-03-17")
        XCTAssertEqual(DutyDay(timeZoneIdentifier: "Europe/Berlin", clock: { [instant] in instant }).today(), "2026-03-18")
        XCTAssertEqual(DutyDay(timeZoneIdentifier: "UTC", clock: { [instant] in instant }).today(), "2026-03-18")
        XCTAssertEqual(DutyDay.today(in: "Pacific/Honolulu", now: instant), "2026-03-17")
    }

    func testAnUnknownZoneFallsBackToChicago() {
        let d = DutyDay(timeZoneIdentifier: "Not/AZone", clock: { [instant] in instant })
        XCTAssertEqual(d.today(), "2026-03-17")
        XCTAssertEqual(d.timeZone.identifier, DutyDay.fallbackTimeZone)
    }

    func testMidnightEdges() {
        // 2026-03-17 04:59:59 UTC is 23:59:59 on the 16th in Chicago; one second later, the 17th.
        let before = Date(timeIntervalSince1970: 1_773_723_599)
        let d = DutyDay(timeZoneIdentifier: "America/Chicago")
        XCTAssertEqual(d.string(for: before), "2026-03-16")
        XCTAssertEqual(d.string(for: before.addingTimeInterval(1)), "2026-03-17")
    }
}
