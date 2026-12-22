import XCTest
@testable import PlatoonCore

/// JSON shaped exactly as server.py writes it: `_user_json()` + the extras on
/// /api/me and /api/auth/sync, `_billing_payload()`, `list_units()`,
/// `get_personnel()` (SELECT * FROM personnel + scheduled_events), and
/// `get_absences()`.
final class ModelDecodingTests: XCTestCase {
    func decode<T: Decodable>(_ type: T.Type, _ json: String) throws -> T {
        try JSONDecoder().decode(type, from: Data(json.utf8))
    }

    func testMeFromApiMe() throws {
        let me = try decode(Me.self, """
        {"id": 7, "username": "jdoe", "email": "j@example.com", "full_name": "Jane Doe",
         "unit_id": 3, "unit_name": "1st Platoon", "unit_slug": "1stplatoon", "role": "leader",
         "root_id": 1, "is_active": true, "timezone": "America/New_York", "needs_unit": false,
         "invited_by": "CPT Smith", "platform_admin": false, "quick_add": true,
         "billing": {"state": "TRIAL", "reason": null, "days_left": 9,
                     "trial_ends_at": "2026-12-31T12:00:00+00:00", "grace_ends_at": "2027-01-03T12:00:00+00:00",
                     "extension_available": true, "subscribed": false, "cancel_at_period_end": false,
                     "current_period_end": null,
                     "prices": [{"lookup_key": "platoon_monthly", "amount": 900, "interval": "month", "currency": "usd"}],
                     "portal_available": false},
         "some_future_key": {"nested": [1, 2, 3]}}
        """)
        XCTAssertEqual(me.id, 7)
        XCTAssertEqual(me.fullName, "Jane Doe")
        XCTAssertEqual(me.unitId, 3)
        XCTAssertEqual(me.unitSlug, "1stplatoon")
        XCTAssertEqual(me.role, "leader")
        XCTAssertEqual(me.rootId, 1)
        XCTAssertEqual(me.timezone, "America/New_York")
        XCTAssertFalse(me.needsUnit)
        XCTAssertTrue(me.quickAdd)
        XCTAssertFalse(me.platformAdmin)
        XCTAssertEqual(me.invitedBy, "CPT Smith")
        XCTAssertNil(me.inviteStatus)
        let b = try XCTUnwrap(me.billing)
        XCTAssertEqual(b.state, "TRIAL")
        XCTAssertEqual(b.daysLeft, 9)
        XCTAssertTrue(b.extensionAvailable)
        XCTAssertFalse(b.isLocked)
        XCTAssertEqual(b.prices, [BillingPrice(lookupKey: "platoon_monthly", amount: 900, interval: "month", currency: "usd")])
    }

    func testMeFromAuthSyncUnattached() throws {
        // A stranger's first sign-in: no unit, no role, billing null, and an
        // invite that was not redeemed.
        let me = try decode(Me.self, """
        {"id": 12, "username": "new@example.com", "email": "new@example.com", "full_name": "",
         "unit_id": null, "unit_name": "", "unit_slug": "", "role": null, "root_id": null,
         "is_active": true, "timezone": "America/Chicago", "needs_unit": true, "invited_by": "",
         "platform_admin": false, "quick_add": false, "billing": null, "invite_status": "expired"}
        """)
        XCTAssertNil(me.unitId)
        XCTAssertNil(me.role)
        XCTAssertTrue(me.needsUnit)
        XCTAssertNil(me.billing)
        XCTAssertEqual(me.inviteStatus, "expired")
    }

    func testMeToleratesMissingKeys() throws {
        let me = try decode(Me.self, #"{"id": 1}"#)
        XCTAssertEqual(me.timezone, DutyDay.fallbackTimeZone)
        XCTAssertTrue(me.needsUnit, "derived from a missing unit_id, as the server derives it")
        XCTAssertTrue(me.isActive)
        XCTAssertNil(me.billing)
        XCTAssertThrowsError(try decode(Me.self, #"{"username": "x"}"#), "id is the one required key")
    }

    func testCompedBilling() throws {
        let b = try decode(BillingInfo.self, """
        {"state": "COMPED", "reason": null, "days_left": null, "trial_ends_at": null, "grace_ends_at": null,
         "extension_available": false, "subscribed": false, "cancel_at_period_end": false,
         "current_period_end": null, "prices": [], "portal_available": false}
        """)
        XCTAssertEqual(b, BillingInfo(state: "COMPED"))
    }

    func testUnitsList() throws {
        let units = try decode([OrgUnit].self, """
        [{"id": 1, "parent_id": null, "kind": "company", "name": "HHC", "slug": "hhc", "count": 2,
          "logo": {"unit_id": 1, "v": "0123456789ab", "name": "HHC"}, "present": 1, "unaccounted": 1},
         {"id": 2, "parent_id": 1, "kind": "platoon", "name": "1st Platoon", "slug": "1stplatoon", "count": 5,
          "logo": {"unit_id": 1, "v": "0123456789ab", "name": "HHC"}, "present": 3, "unaccounted": 0},
         {"id": 3, "parent_id": 1, "kind": "platoon", "name": "2nd Platoon", "slug": "2ndplatoon", "count": 0,
          "logo": null, "present": 0, "unaccounted": 0}]
        """)
        XCTAssertEqual(units.count, 3)
        XCTAssertNil(units[0].parentId)
        XCTAssertEqual(units[1].parentId, 1)
        XCTAssertEqual(units[1].logo, UnitLogo(unitId: 1, v: "0123456789ab", name: "HHC"))
        XCTAssertNil(units[2].logo)
        XCTAssertNil(units[0].rootId, "GET /api/units does not send root_id")
        let tree = UnitTree(units)
        XCTAssertEqual(tree.unitTodayCounts(1), TodayCounts(present: 4, unaccounted: 1))
        XCTAssertEqual(tree.unitHeadcount(1), 7)
        // An older server without the counts: present/unaccounted absent.
        let bare = try decode(OrgUnit.self, #"{"id": 9, "parent_id": 1, "kind": "squad", "name": "A", "slug": "a"}"#)
        XCTAssertNil(bare.present)
        XCTAssertNil(bare.count)
        XCTAssertNil(UnitTree([bare]).unitTodayCounts(9))
    }

    func testPersonnelList() throws {
        let people = try decode([Person].self, """
        [{"id": 41, "rank": "SGT", "last": "Crane", "first": "Ava", "status": "tdy",
          "notes": "Air Assault - Fort Example", "from_date": "2026-03-01", "to_date": "2026-03-30",
          "present_date": "2026-02-27", "no_formation": false, "unit_id": 3, "root_id": 1,
          "scheduled_events": [
            {"id": 900, "person_id": 41, "unit_id": 3, "root_id": 1, "status": "tdy",
             "from_date": "2026-03-01", "to_date": "2026-03-30", "notes": "Air Assault - Fort Example",
             "created_at": "2026-02-20 09:14:00", "state": "active", "series_id": null, "location": ""},
            {"id": 901, "person_id": 41, "unit_id": 3, "root_id": 1, "status": "leave",
             "from_date": "2026-04-02", "to_date": "2026-04-10", "notes": "",
             "created_at": "2026-02-21 10:00:00", "state": "scheduled",
             "series_id": "0123456789abcdef0123456789abcdef", "location": ""}]},
         {"id": 42, "rank": null, "last": "Imported", "first": null, "status": "present",
          "notes": null, "unit_id": 3, "root_id": 1}]
        """)
        let crane = people[0]
        XCTAssertEqual(crane.rank, "SGT")
        XCTAssertEqual(crane.fromDate, "2026-03-01")
        XCTAssertEqual(crane.toDate, "2026-03-30")
        XCTAssertEqual(crane.presentDate, "2026-02-27")
        XCTAssertEqual(crane.unitId, 3)
        XCTAssertEqual(crane.scheduledEvents.map(\.id), [900, 901])
        XCTAssertEqual(crane.upcomingEvents.map(\.id), [901], "the roster shows only state == scheduled as upcoming")
        XCTAssertEqual(crane.scheduledEvents[1].seriesId, "0123456789abcdef0123456789abcdef")
        XCTAssertNil(crane.scheduledEvents[0].seriesId)

        // A row with NULLs and missing optional keys (no dates, no present_date,
        // no no_formation, no scheduled_events) still decodes, to the web's fallbacks.
        let imported = people[1]
        XCTAssertEqual(imported.rank, "")
        XCTAssertEqual(imported.first, "")
        XCTAssertEqual(imported.notes, "")
        XCTAssertEqual(imported.fromDate, "")
        XCTAssertEqual(imported.presentDate, "")
        XCTAssertFalse(imported.noFormation)
        XCTAssertEqual(imported.scheduledEvents, [])
        XCTAssertEqual(reportName(imported), "      Imported")
        XCTAssertTrue(isUnaccounted(imported, today: "2026-03-17"))
    }

    func testAbsenceHistory() throws {
        let res = try decode(AbsencesResponse.self, """
        {"absences": [
          {"id": 5, "person_id": 41, "unit_id": 3, "root_id": 1, "status": "late", "from_date": "2026-03-17",
           "to_date": "2026-03-17", "notes": "Traffic", "created_at": "2026-03-17 06:41:12",
           "state": "completed", "series_id": null, "location": ""},
          {"id": 4, "person_id": 41, "unit_id": 3, "root_id": 1, "status": "leave", "from_date": "2026-01-02",
           "to_date": "", "notes": "", "created_at": "2025-12-20 11:00:00", "state": "completed"}]}
        """)
        XCTAssertEqual(res.absences.map(\.state), ["completed", "completed"])
        XCTAssertEqual(res.absences[0].notes, "Traffic")
        XCTAssertEqual(res.absences[1].toDate, "")
        XCTAssertEqual(res.absences[1].location, "")
    }

    func testErrorBodies() throws {
        let field = try decode(APIErrorBody.self, #"{"error": "DOD ID is exactly 10 digits.", "field": "dod_id"}"#)
        XCTAssertEqual(field.field, "dod_id")
        XCTAssertNil(field.code)

        let inactive = try decode(APIErrorBody.self,
                                  #"{"error": "This account has been deactivated.", "code": "account_inactive", "is_active": false}"#)
        XCTAssertTrue(inactive.isAccountInactive)
        XCTAssertEqual(inactive.isActive, false)

        let locked = try decode(APIErrorBody.self, """
        {"error": "subscription_required", "billing": {"state": "LOCKED", "reason": "trial_expired",
         "days_left": null, "trial_ends_at": "2026-01-01T00:00:00+00:00", "grace_ends_at": "2026-01-04T00:00:00+00:00",
         "extension_available": false, "subscribed": false, "cancel_at_period_end": false,
         "current_period_end": null, "prices": [], "portal_available": true}}
        """)
        XCTAssertTrue(locked.isSubscriptionRequired)
        XCTAssertEqual(locked.billing?.isLocked, true)
        XCTAssertEqual(locked.billing?.reason, "trial_expired")
    }

    func testRoundTripsThroughEncoding() throws {
        let p = Person(id: 1, rank: "SPC", last: "A", first: "B", unitId: 2, status: "leave",
                       fromDate: "2026-03-01", toDate: "2026-03-05", noFormation: true,
                       scheduledEvents: [Absence(id: 3, personId: 1, status: "leave", fromDate: "2026-03-01")])
        let data = try JSONEncoder().encode(p)
        let json = String(decoding: data, as: UTF8.self)
        XCTAssertTrue(json.contains("\"from_date\""), json)
        XCTAssertEqual(try JSONDecoder().decode(Person.self, from: data), p)
    }
}
