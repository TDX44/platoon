import XCTest
@testable import PlatoonCore

/// The soldier page's profile: what is shown, and what a save sends.
final class ProfileTests: XCTestCase {
    private func profile(_ values: [String: String] = [:]) -> SoldierProfile {
        SoldierProfile(Dictionary(uniqueKeysWithValues: PROFILE_FIELDS.map { ($0, values[$0] ?? "") }))
    }

    func testFieldsAndGroupsAgreeWithTheJS() {
        XCTAssertEqual(PROFILE_FIELDS, JSExpected.profileFields)
        XCTAssertEqual(PROFILE_GROUPS.map { g in "\(g.title): " + g.fields.map { "\($0.key)=\($0.label)" }.joined(separator: ", ") },
                       JSExpected.detailGroups)
    }

    func testTextsAgreeWithTheJS() {
        for (fields, want) in JSExpected.addresses { XCTAssertEqual(profile(fields).addressText, want) }
        for (raw, want) in JSExpected.weaponTexts { XCTAssertEqual(weaponsText(raw), want) }
        for (rows, want) in JSExpected.weaponRows { XCTAssertEqual(weaponsJSON(rows.map { WeaponQual(weapon: $0.0, date: $0.1) }), want) }
        XCTAssertEqual(profile(["ets_date": "2027-06-30"]).text("ets_date"), "30JUN2027")
        XCTAssertEqual(profile(["ets_date": "June 27"]).text("ets_date"), "June 27")
    }

    func testAnIncompleteAnswerIsNotAnEmptyProfile() throws {
        let whole = Dictionary(uniqueKeysWithValues: PROFILE_FIELDS.map { ($0, "x" as Any) }).merging(["person_id": 4, "root_id": 1]) { $1 }
        func read(_ d: [String: Any]) throws -> SoldierProfile {
            try JSONDecoder().decode(SoldierProfile.self, from: JSONSerialization.data(withJSONObject: d))
        }
        XCTAssertEqual(try read(whole)["mos"], "x")
        var missing = whole; missing["address"] = nil
        XCTAssertThrowsError(try read(missing))
        var odd = whole; odd["address"] = 12
        XCTAssertThrowsError(try read(odd))
        var nobody = whole; nobody["person_id"] = nil
        XCTAssertThrowsError(try read(nobody))
        var null = whole; null["mos"] = NSNull()
        XCTAssertEqual(try read(null)["mos"], "")
    }

    func testAnUntouchedFormSendsNothing() {
        // Every one of these the form shows differently from how it is stored,
        // or the rules would refuse today.
        let old = profile(["phone": "3125550142", "emergency_phone": "+999 123 4567", "address": "12 Old Rd", "mos": " 11b ",
                           "clearance": "Yankee White", "weapons_qual": "M4 qual 14MAR26", "email": "not an address",
                           "date_of_rank": "spring", "address_state": "tx"])
        let d = ProfileDraft(old)
        XCTAssertEqual(d.changes, [:])
        XCTAssertFalse(d.isDirty)
        XCTAssertEqual(d.problems, [:])
        XCTAssertEqual(d["clearance"], "Yankee White", "shown, though it is not on the list")
        XCTAssertEqual(d[phone: "phone"].national, "(312) 555-0142")
    }

    func testOnlyChangedFieldsAreSentAndChecked() {
        var d = ProfileDraft(profile(["phone": "3125550142", "email": "broken", "section": "2nd"]))
        d["section"] = " 3rd "
        XCTAssertEqual(d.changes, ["section": "3rd"])
        XCTAssertEqual(d.problems, [:], "the old email is not this leader's problem")
        d["email"] = "still broken"
        XCTAssertNotNil(d.problems["email"])
        d["email"] = "broken"; d["section"] = "2nd"
        XCTAssertFalse(d.isDirty, "typed back to what it was")
    }

    func testPhonesKeepTheirCountry() {
        var d = ProfileDraft(profile(["phone": "3125550142"]))
        d[phone: "phone"].type("+44 20 7946 0958")
        XCTAssertEqual(d[phone: "phone"].dial, "44")
        XCTAssertEqual(d.changes, ["phone": "+44 20 7946 0958"])
        XCTAssertEqual(d.problems, [:])
        // An unknown country is refused, never read as the one picked before.
        d[phone: "phone"].type("+999 123 4567")
        XCTAssertNotNil(d.problems["phone"])
        XCTAssertEqual(d.changes["phone"], "+999 123 4567")
        d[phone: "phone"] = PhoneInput("")
        d[phone: "phone"].type("DSN 312-555-0100")
        XCTAssertEqual(d.changes["phone"], "DSN 312-555-0100")
        d[phone: "phone"].type("3125550143")
        d[phone: "phone"].tidy()
        XCTAssertEqual(d[phone: "phone"].national, "(312) 555-0143")
        d[phone: "phone"].type("")
        XCTAssertEqual(d.changes["phone"], "", "cleared on purpose")
    }

    func testAnOldAddressIsKeptUntilDiscarded() {
        let old = profile(["address": "12 Old Rd"])
        XCTAssertEqual(old.oldAddress, "12 Old Rd")
        var d = ProfileDraft(old)
        d["address_city"] = "Killeen"
        XCTAssertEqual(d.changes, ["address_city": "Killeen"], "filling in the parts does not drop the old text")
        d.discardsOldAddress = true
        XCTAssertEqual(d.changes, ["address_city": "Killeen", "address": ""])
        XCTAssertEqual(profile(["address": "12 Old Rd", "address_zip": "76544"]).oldAddress, "")
    }

    func testOldWeaponsTextIsKeptUntilReplacedOrDiscarded() {
        let old = profile(["weapons_qual": "M4 qual 14MAR26"])
        XCTAssertEqual(old.oldWeapons, "M4 qual 14MAR26")
        var d = ProfileDraft(old)
        d.addWeapon()
        XCTAssertEqual(d.changes, [:], "an empty row replaces nothing")
        d.setWeapon(d.weapons[0].id, weapon: "M4", date: "2026-03-14")
        XCTAssertEqual(d.changes["weapons_qual"], #"[{"weapon":"M4","date":"2026-03-14"}]"#)
        d.removeWeapon(d.weapons[0].id)
        XCTAssertEqual(d.changes, [:])
        d.discardsOldWeapons = true
        XCTAssertEqual(d.changes, ["weapons_qual": ""])
    }

    func testWeaponRows() {
        var d = ProfileDraft(profile(["weapons_qual": #"[{"weapon":"M4","date":""},{"weapon":"M9","date":""}]"#]))
        XCTAssertEqual(d.changes, [:])
        d.setWeapon(d.weapons[1].id, date: "2026-03-14")
        XCTAssertEqual(d.changes["weapons_qual"], #"[{"weapon":"M4","date":""},{"weapon":"M9","date":"2026-03-14"}]"#)
        d.addWeapon("", "2026-03-15")
        XCTAssertEqual(d.problems["weapons_qual"], "Pick a weapon, or remove the row.")
        for row in d.weapons { d.removeWeapon(row.id) }
        XCTAssertEqual(d.changes, ["weapons_qual": ""])
    }

    func testRebasingKeepsTheEditsAndTakesTheRest() {
        var d = ProfileDraft(profile(["phone": "3125550142", "section": "2nd", "mos": "11B"]))
        d["section"] = "3rd"
        d.addWeapon("M4", "2026-03-14")
        let fresh = profile(["phone": "3125550199", "section": "HQ", "mos": "11B"])
        let r = d.rebased(on: fresh)
        XCTAssertEqual(Set(r.changes.keys), ["section", "weapons_qual"])
        XCTAssertEqual(r["section"], "3rd")
        XCTAssertEqual(r[phone: "phone"].national, "(312) 555-0199", "another leader's number is not put back")
        XCTAssertFalse(d.rebased(on: profile(["section": "3rd", "weapons_qual": d.changes["weapons_qual"]!])).isDirty,
                       "it was saved after all")
    }

    func testIdentitySendsOnlyWhatChangedAndNeverAStatus() throws {
        let p = Person(id: 3, rank: "SGT", last: "Boone", first: "Riley", unitId: 11, status: "leave", notes: "n", fromDate: "2026-03-01")
        var d = IdentityDraft(p)
        XCTAssertFalse(d.isDirty)
        d.noFormation = true
        d.last = " Boone "
        let json = try JSONSerialization.jsonObject(with: JSONEncoder().encode(d.changes)) as? [String: Any]
        XCTAssertEqual(json?.keys.sorted(), ["no_formation"])
        d.last = ""; d.rank = "Chief"; d.first = "R2"
        XCTAssertEqual(d.problems["last"], "Required.")
        XCTAssertEqual(d.problems["rank"], "Pick a rank.")
        XCTAssertNotNil(d.problems["first"])
        d.last = "Boone-Hall"; d.rank = "SSG"; d.first = "Riley"
        XCTAssertEqual(d.problems, [:])
        let moved = d.rebased(on: Person(id: 3, rank: "SGT", last: "Boone", first: "Ryley", unitId: 11, status: "present"))
        XCTAssertEqual([moved.rank, moved.last, moved.first], ["SSG", "Boone-Hall", "Ryley"])
        XCTAssertTrue(d.changes.isOn(Person(id: 3, rank: "SSG", last: "Boone-Hall", first: "x", unitId: 11, status: "present", noFormation: true)))
        XCTAssertFalse(d.changes.isOn(p))
    }

    func testAnOldRankOffTheListIsNotAProblemUntilChanged() {
        var d = IdentityDraft(Person(id: 3, rank: "SP5", last: "Old", first: "Al", unitId: 11, status: "present"))
        d.first = "Alan"
        XCTAssertEqual(d.problems, [:])
    }
}
