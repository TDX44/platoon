import XCTest
@testable import PlatoonCore

/// Port of tests/test_validation.py: its shared CASES table checked against
/// what index.html's validateField()/normalizeField() return under node
/// (JSExpected.validation, which that test proves equal to validation.py),
/// then its stated verdicts and normalisations.
final class ValidationTests: XCTestCase {

    func testEveryCaseAgreesWithTheJS() {
        XCTAssertEqual(JSExpected.validation.count, 107)
        var drift: [String] = []
        for (field, value, jsErr, jsNorm) in JSExpected.validation {
            let err = validateField(field, value) ?? ""
            let norm = normalizeField(field, value)
            if err != jsErr { drift.append("validate \(field)=\(value.prefix(40)): swift=\(err) js=\(jsErr)") }
            if norm != jsNorm { drift.append("normalize \(field)=\(value.prefix(40)): swift=\(norm) js=\(jsNorm)") }
        }
        XCTAssertEqual(drift, [], "PlatoonCore and index.html disagree")
    }

    static let x300 = String(repeating: "x", count: 300)

    // EXPECTED_OK
    static let expectedOK: [(String, String)] = [
        ("phone", "212-555-0143"), ("phone", "1-212-555-0143"),
        ("phone", "DSN 312-555-0100"), ("phone", "212-555-0143 x204"),
        ("email", "first.last@army.mil"), ("dod_id", "1234567890"), ("mos", "155E"),
        ("mos", "11b"), ("last", "O'Brien"), ("last", "Walker-Leahy"), ("last", "St. John"),
        ("clearance", "TS/SCI"), ("dob", "1992-02-29"), ("ets_date", "2027-06-30"),
        ("address_street", "123 Main St"), ("address_city", "Fort Walton Beach"),
        ("address_city", "O'Fallon"), ("address_state", "FL"), ("address_state", "AE"),
        ("address_zip", "32547"), ("address_zip", "32547-1234"),
        ("weapons_qual", "M4 qual 14MAR26"), ("profile_notes", x300),
        ("phone", "+49 30 12345678"), ("phone", "+44 20 7946 0958"),
        ("phone", "+1 212 555 0143"), ("phone", "+351 912 345 678"),
        ("emergency_phone", "+82 2 7914 4000"),
    ]

    // EXPECTED_BAD
    static let expectedBad: [(String, String)] = [
        ("phone", "555-1234"), ("phone", "21255501431"),
        ("phone", "+49 12"), ("phone", "+999 123 4567"), ("phone", "+49 1234567890123456"),
        ("emergency_phone", "310555014"),
        ("email", "nope"), ("email", "a@b"), ("email", "a b@c.com"),
        ("dod_id", "123456789"), ("dod_id", "12345678901"), ("dod_id", "12345678ab"),
        ("mos", "1B"), ("mos", "1155E"), ("mos", "11"), ("mos", "11BB"),
        ("last", "Smith2"), ("last", "2Pac"), ("spouse_dependents", "2 kids"),
        ("clearance", "secret"), ("clearance", "Cosmic"),
        ("dob", "1990-02-30"), ("dob", "1990-13-01"), ("dob", "90-01-01"), ("dob", "1800-01-01"),
        ("medical_date", "2026-11-31"),
        ("address_city", "Apt 4"), ("address_city", "90210"),
        ("address_state", "XX"), ("address_state", "Florida"),
        ("address_zip", "3254"), ("address_zip", "ABCDE"),
        ("weapons_qual", "[{\"weapon\":\"Trebuchet\",\"date\":\"\"}]"),
        ("weapons_qual", "[{\"weapon\":\"M4\",\"date\":\"2026-02-30\"}]"),
        ("weapons_qual", "[{\"weapon\":\"\",\"date\":\"\"}]"),
        ("section", String(repeating: "x", count: 201)),
    ]

    func testStatedVerdicts() {
        for (f, v) in Self.expectedOK { XCTAssertNil(validateField(f, v), "\(f)=\(v) should be allowed") }
        for (f, v) in Self.expectedBad { XCTAssertNotNil(validateField(f, v), "\(f)=\(v.prefix(40)) should be rejected") }
        for f in ["phone", "email", "dod_id", "mos", "last", "clearance", "dob", "weapons_qual"] {
            XCTAssertNil(validateField(f, ""), f)
            XCTAssertNil(validateField(f, nil), f)
        }
    }

    func testNormalisation() {
        XCTAssertEqual(normalizeField("phone", "212-555-0143"), "(212) 555-0143")
        XCTAssertEqual(normalizeField("mos", "11b"), "11B")
        XCTAssertEqual(normalizeField("dod_id", "123-456-7890"), "1234567890")
        XCTAssertEqual(normalizeField("address_state", "fl"), "FL")
        XCTAssertEqual(normalizeField("address_zip", "325471234"), "32547-1234")
        XCTAssertEqual(normalizeField("clearance", "TS-SCI"), "TS/SCI")
        XCTAssertEqual(normalizeField("clearance", "secret"), "Secret")
        XCTAssertEqual(normalizeField("clearance", "  TOP   SECRET  "), "Top Secret")
        for raw in ["TS-SCI", "secret", "ts"] {
            XCTAssertNil(validateField("clearance", normalizeField("clearance", raw)), raw)
        }
        XCTAssertEqual(normalizeField("clearance", "Cosmic"), "Cosmic")
        XCTAssertNotNil(validateField("clearance", "Cosmic"))

        var updates = ["clearance": "TS-SCI", "mos": "11b", "phone": "212-555-0143"]
        XCTAssertTrue(validateProfile(&updates).isEmpty)
        XCTAssertEqual(updates, ["clearance": "TS/SCI", "mos": "11B", "phone": "(212) 555-0143"])

        // Idempotent, or a round trip through the form would keep changing the row.
        for (field, value, _, _) in JSExpected.validation {
            let once = normalizeField(field, value)
            XCTAssertEqual(normalizeField(field, once), once, "\(field)=\(value.prefix(40))")
        }
    }

    func testVocabularies() {
        // Sizes and ends pinned to index.html / validation.py; the JS test compares
        // those two list-for-list, and these are copied from them.
        XCTAssertEqual(CLEARANCES, ["", "None", "Confidential", "Interim Secret", "Secret",
                                    "Interim Top Secret", "Top Secret", "TS/SCI"])
        XCTAssertEqual(WEAPONS.count, 25)
        XCTAssertEqual(WEAPONS.first, "M4"); XCTAssertEqual(WEAPONS.last, "M590")
        XCTAssertEqual(US_STATES.count, 60)
        XCTAssertEqual(US_STATES.suffix(3), ["AA", "AE", "AP"])
        XCTAssertEqual(PHONE_COUNTRIES.count, 94)
        XCTAssertEqual(PHONE_COUNTRIES.first, PhoneCountry("United States", "US", "1"))
        XCTAssertEqual(PHONE_COUNTRIES.last, PhoneCountry("Nicaragua", "NI", "505"))
        for c in PHONE_COUNTRIES {
            XCTAssertTrue(c.dial.allSatisfy(isASCIIDigit) && (1...3).contains(c.dial.count), c.name)
            XCTAssertTrue(c.iso.count == 2 && c.iso == c.iso.uppercased(), c.name)
        }
        XCTAssertEqual(DIAL_CODES.first?.count, 3)
        XCTAssertEqual(DIAL_CODES.suffix(3), ["92", "94", "1"], "longest first, then lexicographic")
        XCTAssertLessThan(DIAL_CODES.firstIndex(of: "351")!, DIAL_CODES.firstIndex(of: "34")!)
    }

    func testPhoneHelpers() {
        // Splitting and rejoining is a fixed point.
        for raw in ["(212) 555-0143", "+49 30 12345678", "+44 20 7946 0958", "", "DSN 1"] {
            let (dial, national) = phoneSplit(raw)
            let again = phoneSplit(phoneJoin(dial, national))
            XCTAssertEqual(again.dial, dial, raw)
            XCTAssertEqual(again.national, national, raw)
        }
        XCTAssertEqual(phoneSplit("+351 912 345 678").dial, "351")
        XCTAssertEqual(phoneSplit("+351 912 345 678").national, "912 345 678")
        XCTAssertEqual(phoneSplit("+999 123 4567").dial, "")
        XCTAssertEqual(phoneSplit("+999 123 4567").national, "+999 123 4567")
        XCTAssertEqual(maxNationalDigits("1"), 10)
        XCTAssertEqual(maxNationalDigits("49"), 13)
        XCTAssertEqual(maxNationalDigits("351"), 12)
        XCTAssertEqual(phoneE164("+49 30 12345678"), "+493012345678")
        XCTAssertEqual(phoneE164("(212) 555-0143"), "+12125550143")
        XCTAssertEqual(phoneE164("21255501431"), "", "an 11-digit +1 number is not dialable")
        XCTAssertEqual(formatPhone("+49   30  12345678"), "+49 30 12345678")
    }

    func testParseWeapons() {
        XCTAssertEqual(parseWeapons(""), [])
        XCTAssertEqual(parseWeapons("[{\"weapon\":\"M4\",\"date\":\"2026-03-14\"}]"),
                       [WeaponQual(weapon: "M4", date: "2026-03-14")])
        XCTAssertNil(parseWeapons("M4 qual 14MAR26"))
        XCTAssertNil(parseWeapons("{\"weapon\":\"M4\"}"))
        XCTAssertNil(parseWeapons("[1]"))
        // JS String(x || ''): falsy is '', true is "true", a number is its digits.
        XCTAssertEqual(parseWeapons("[{\"weapon\":null,\"date\":0},{\"weapon\":true,\"date\":5}]"),
                       [WeaponQual(weapon: "", date: ""), WeaponQual(weapon: "true", date: "5")])
    }
}
