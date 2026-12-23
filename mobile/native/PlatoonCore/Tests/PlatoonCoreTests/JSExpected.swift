// GENERATED from the JS: expected values below are the output of
// buildReport() (tests/test_report_js.py's harness) and of validateField() /
// normalizeField() (tests/test_validation.py's run_js), lifted out of
// index.html and run under node 24. Regenerate rather than hand-edit.
@testable import PlatoonCore

enum JSExpected {
    /// tests/test_report_js.py ROSTER (from/to are from_date/to_date here).
    static let roster: [Person] = [
        Person(id: 1, rank: "SFC", last: "Boone", first: "A", unitId: 2, status: "present", presentDate: "2026-03-17"),
        Person(id: 2, rank: "SGT", last: "Crane", first: "A", unitId: 3, status: "present", presentDate: "2026-03-17"),
        Person(id: 3, rank: "SPC", last: "Ash", first: "A", unitId: 2, status: "leave", fromDate: "2026-03-10", toDate: "2026-03-20"),
        Person(id: 4, rank: "PFC", last: "Dale", first: "A", unitId: 3, status: "pass", fromDate: "2026-03-17", toDate: "2026-03-18"),
        Person(id: 5, rank: "SPC", last: "Eve", first: "A", unitId: 3, status: "tdy", notes: "Air Assault - Fort Example", fromDate: "2026-03-01", toDate: "2026-03-30"),
        Person(id: 6, rank: "PV2", last: "Fox", first: "A", unitId: 2, status: "late", notes: "Traffic", fromDate: "2026-03-17", toDate: "2026-03-17"),
        Person(id: 7, rank: "SPC", last: "Gray", first: "A", unitId: 3, status: "present"),
        Person(id: 8, rank: "1SG", last: "Hale", first: "A", unitId: 1, status: "present", presentDate: "2026-03-17"),
        Person(id: 9, rank: "SPC", last: "Ivy", first: "A", unitId: 2, status: "ftr"),
    ]
    /// Extra edge cases (blank/unknown rank, Other with notes, open ranges, rollover dates).
    static let edgePeople: [Person] = [
        Person(id: 1, rank: "", last: "Norank", first: "", unitId: 2, status: "present", presentDate: "2026-03-17"),
        Person(id: 2, rank: "XYZ", last: "Unknownrank", first: "A", unitId: 2, status: "present", presentDate: "2026-03-17"),
        Person(id: 3, rank: "SGT", last: "Other1", first: "A", unitId: 2, status: "other", notes: "Quarters", fromDate: "2026-03-16"),
        Person(id: 4, rank: "SGT", last: "Other2", first: "A", unitId: 2, status: "other"),
        Person(id: 5, rank: "SPC", last: "Exc", first: "A", unitId: 2, status: "excused", fromDate: "2026-03-17", toDate: "2026-03-17"),
        Person(id: 6, rank: "SPC", last: "Tdy2", first: "A", unitId: 2, status: "tdy", notes: "Ranger School", fromDate: "2026-02-30", toDate: "2026-04-01"),
        Person(id: 7, rank: "PFC", last: "leave1", first: "A", unitId: 2, status: "leave", fromDate: "2026-03-01"),
        Person(id: 8, rank: "PFC", last: "Leave2", first: "A", unitId: 2, status: "leave", fromDate: "2026-03-01", toDate: "2026-03-18"),
        Person(id: 9, rank: "PFC", last: "Pass1", first: "A", unitId: 2, status: "pass", toDate: "2026-03-18"),
        Person(id: 10, rank: "SPC", last: "Ftr", first: "A", unitId: 2, status: "ftr", notes: "x"),
        Person(id: 11, rank: "CPT", last: "álvarez", first: "A", unitId: 2, status: "present", presentDate: "2026-03-17"),
        Person(id: 12, rank: "CPT", last: "Alvarez", first: "A", unitId: 2, status: "present", presentDate: "2026-03-17"),
        Person(id: 13, rank: "SPC", last: "Late2", first: "A", unitId: 2, status: "late", notes: "  ", fromDate: "2026-03-17", toDate: "2026-03-17"),
    ]
    /// buildReport(ROSTER, ...) keyed by case name.
    static let report: [String: String] = [
        "flat": "HHC\n17 Mar 2026\n9 Assigned\n\nPDY 3\n1SG   Hale, A\nSFC   Boone, A\nSGT   Crane, A\n\nLeave & Pass 2\nPFC   Dale, A  17MAR-18MAR\nSPC   Ash, A  10MAR-20MAR\n\nTDY 1\nSPC   Eve, A  Air Assault | Fort Example | 1MAR-30MAR\n\nLATE 1\nPV2   Fox, A  Traffic\n\nFTR 1\nSPC   Ivy, A\n\nUNACCOUNTED 1\nSPC   Gray, A",
        "tree": "HHC\n17 Mar 2026\n9 Assigned\n\nBY UNIT\n1st PLT: 4 Assigned, 1 PDY, 1 Leave & Pass, 1 Late, 1 FTR\n2nd PLT: 4 Assigned, 1 PDY, 1 TDY, 1 Leave & Pass, 1 Unaccounted\nHQ: 1 Assigned, 1 PDY\nTOTAL: 9 Assigned, 3 PDY, 1 TDY, 2 Leave & Pass, 1 Late, 1 FTR, 1 Unaccounted\n\nPDY 3\n1SG   Hale, A\nSFC   Boone, A\nSGT   Crane, A\n\nLeave & Pass 2\nPFC   Dale, A  17MAR-18MAR\nSPC   Ash, A  10MAR-20MAR\n\nTDY 1\nSPC   Eve, A  Air Assault | Fort Example | 1MAR-30MAR\n\nLATE 1\nPV2   Fox, A  Traffic\n\nFTR 1\nSPC   Ivy, A\n\nUNACCOUNTED 1\nSPC   Gray, A",
        "split": "HHC\n17 Mar 2026\n9 Assigned\n\nPDY 3\n1SG   Hale, A\nSFC   Boone, A\nSGT   Crane, A\n\nLeave 1\nSPC   Ash, A  10MAR-20MAR\n\nPass 1\nPFC   Dale, A  17MAR-18MAR\n\nTDY 1\nSPC   Eve, A  Air Assault | Fort Example | 1MAR-30MAR\n\nLATE 1\nPV2   Fox, A  Traffic\n\nFTR 1\nSPC   Ivy, A\n\nUNACCOUNTED 1\nSPC   Gray, A",
        "splitTree": "HHC\n17 Mar 2026\n9 Assigned\n\nBY UNIT\n1st PLT: 4 Assigned, 1 PDY, 1 Leave, 1 Late, 1 FTR\n2nd PLT: 4 Assigned, 1 PDY, 1 TDY, 1 Pass, 1 Unaccounted\nHQ: 1 Assigned, 1 PDY\nTOTAL: 9 Assigned, 3 PDY, 1 TDY, 1 Leave, 1 Pass, 1 Late, 1 FTR, 1 Unaccounted\n\nPDY 3\n1SG   Hale, A\nSFC   Boone, A\nSGT   Crane, A\n\nLeave 1\nSPC   Ash, A  10MAR-20MAR\n\nPass 1\nPFC   Dale, A  17MAR-18MAR\n\nTDY 1\nSPC   Eve, A  Air Assault | Fort Example | 1MAR-30MAR\n\nLATE 1\nPV2   Fox, A  Traffic\n\nFTR 1\nSPC   Ivy, A\n\nUNACCOUNTED 1\nSPC   Gray, A",
        "strengthFlat": "HHC\n17 Mar 2026\n\n9 Assigned, 3 PDY, 1 TDY, 2 Leave & Pass, 1 Late, 1 FTR, 1 Unaccounted",
        "strengthTree": "HHC\n17 Mar 2026\n\n1st PLT: 4 Assigned, 1 PDY, 1 Leave & Pass, 1 Late, 1 FTR\n2nd PLT: 4 Assigned, 1 PDY, 1 TDY, 1 Leave & Pass, 1 Unaccounted\nHQ: 1 Assigned, 1 PDY\nTOTAL: 9 Assigned, 3 PDY, 1 TDY, 2 Leave & Pass, 1 Late, 1 FTR, 1 Unaccounted",
    ]
    static let big = "HHC\n17 Mar 2026\n20 Assigned\n\nPDY 20\nSPC   Z00, A\nSPC   Z01, A\nSPC   Z02, A\nSPC   Z03, A\nSPC   Z04, A\nSPC   Z05, A\nSPC   Z06, A\nSPC   Z07, A\nSPC   Z08, A\nSPC   Z09, A\nSPC   Z10, A\nSPC   Z11, A\nSPC   Z12, A\nSPC   Z13, A\nSPC   Z14, A\nSPC   Z15, A\nSPC   Z16, A\nSPC   Z17, A\nSPC   Z18, A\nSPC   Z19, A"
    static let odd = "HHC\n17 Mar 2026\n1 Assigned\n\nPDY 0\n\nOTHER 1\nSPC   Odd, A  Other"
    static let noFormationDetailed = "HHC\n17 Mar 2026\n3 Assigned\n\nPDY 2\nSFC   Boone, A\nSPC   Clerk, A\n\nUNACCOUNTED 1\nSPC   Late, A"
    static let noFormationStrength = "HHC\n17 Mar 2026\n\n3 Assigned, 1 PDY, 1 Not in formation, 1 Unaccounted"
    static let edgeDetailed = "HHC\n17 Mar 2026\n13 Assigned\n\nPDY 4\n      Norank\nXYZ   Unknownrank, A\nCPT   Alvarez, A\nCPT   álvarez, A\n\nLeave & Pass 3\nPFC   Leave2, A  1MAR-18MAR\nPFC   Pass1, A  -18MAR\nPFC   leave1, A  1MAR-\n\nTDY 1\nSPC   Tdy2, A  Ranger School | 2MAR-1APR\n\nLATE 1\nSPC   Late2, A\n\nEXCUSED 1\nSPC   Exc, A\n\nOTHER 2\nSGT   Other1, A  Other: Quarters | 16MAR-\nSGT   Other2, A  Other\n\nFTR 1\nSPC   Ftr, A"
    static let edgeStrength = "HHC\n17 Mar 2026\n\n13 Assigned, 4 PDY, 1 TDY, 3 Leave & Pass, 1 Late, 1 Excused, 2 Other, 1 FTR"
    static let edgeSplitGrouped = "HHC\n17 Mar 2026\n13 Assigned\n\nBY UNIT\nA: 13 Assigned, 4 PDY, 1 TDY, 2 Leave, 1 Pass, 1 Late, 1 Excused, 2 Other, 1 FTR\nTOTAL: 13 Assigned, 4 PDY, 1 TDY, 2 Leave, 1 Pass, 1 Late, 1 Excused, 2 Other, 1 FTR\n\nPDY 4\n      Norank\nXYZ   Unknownrank, A\nCPT   Alvarez, A\nCPT   álvarez, A\n\nLeave 2\nPFC   Leave2, A  1MAR-18MAR\nPFC   leave1, A  1MAR-\n\nPass 1\nPFC   Pass1, A  -18MAR\n\nTDY 1\nSPC   Tdy2, A  Ranger School | 2MAR-1APR\n\nLATE 1\nSPC   Late2, A\n\nEXCUSED 1\nSPC   Exc, A\n\nOTHER 2\nSGT   Other1, A  Other: Quarters | 16MAR-\nSGT   Other2, A  Other\n\nFTR 1\nSPC   Ftr, A"
    /// (text, reportTextKey(7, text)).
    static let textKeys: [(String, String)] = [
        ("", "7:0:45h"),
        ("HHC", "7:3:376giu"),
        ("Álvarez – 1MAR 😀", "7:17:bigec3"),
        ("HHC\n17 Mar 2026\n9 Assigned\n\nBY UNIT\n1st PLT: 4 Assigned, 1 PDY, 1 Leave & Pass, 1 Late, 1 FTR\n2nd PLT: 4 Assigned, 1 PDY, 1 TDY, 1 Leave & Pass, 1 Unaccounted\nHQ: 1 Assigned, 1 PDY\nTOTAL: 9 Assigned, 3 PDY, 1 TDY, 2 Leave & Pass, 1 Late, 1 FTR, 1 Unaccounted\n\nPDY 3\n1SG   Hale, A\nSFC   Boone, A\nSGT   Crane, A\n\nLeave & Pass 2\nPFC   Dale, A  17MAR-18MAR\nSPC   Ash, A  10MAR-20MAR\n\nTDY 1\nSPC   Eve, A  Air Assault | Fort Example | 1MAR-30MAR\n\nLATE 1\nPV2   Fox, A  Traffic\n\nFTR 1\nSPC   Ivy, A\n\nUNACCOUNTED 1\nSPC   Gray, A", "7:518:oszj70"),
    ]
    /// (field, value, validateField ('' = ok), normalizeField) for every CASES row.
    static let validation: [(String, String, String, String)] = [
        ("phone", "", "", ""),
        ("phone", "2125550143", "", "(212) 555-0143"),
        ("phone", "212-555-0143", "", "(212) 555-0143"),
        ("phone", "+1 (212) 555-0143", "", "(212) 555-0143"),
        ("phone", "1-212-555-0143", "", "(212) 555-0143"),
        ("phone", "555-1234", "A +1 number is exactly 10 digits.", "555-1234"),
        ("phone", "212-555-0143 x204", "", "212-555-0143 x204"),
        ("phone", "DSN 312-555-0100", "", "DSN 312-555-0100"),
        ("phone", "21255501431", "A +1 number is exactly 10 digits.", "21255501431"),
        ("emergency_phone", "3105550147", "", "(310) 555-0147"),
        ("emergency_phone", "310555014", "A +1 number is exactly 10 digits.", "310555014"),
        ("phone", "+49 30 12345678", "", "+49 30 12345678"),
        ("phone", "+49 3012345678", "", "+49 3012345678"),
        ("phone", "+44 20 7946 0958", "", "+44 20 7946 0958"),
        ("phone", "+1 212 555 0143", "", "(212) 555-0143"),
        ("phone", "+49 12", "Enter at least 4 digits after +49.", "+49 12"),
        ("phone", "+351 912 345 678", "", "+351 912 345 678"),
        ("phone", "+61 2 9374 4000", "", "+61 2 9374 4000"),
        ("phone", "+999 123 4567", "Pick the country code from the list.", "+999 123 4567"),
        ("phone", "+49 1234567890123456", "At most 13 digits after +49.", "+49 1234567890123456"),
        ("emergency_phone", "+82 2 7914 4000", "", "+82 2 7914 4000"),
        ("email", "", "", ""),
        ("email", "a@b.co", "", "a@b.co"),
        ("email", "first.last@army.mil", "", "first.last@army.mil"),
        ("email", "nope", "Enter a valid email address.", "nope"),
        ("email", "a@b", "Enter a valid email address.", "a@b"),
        ("email", "a b@c.com", "Enter a valid email address.", "a b@c.com"),
        ("email", "a@@b.com", "Enter a valid email address.", "a@@b.com"),
        ("dod_id", "", "", ""),
        ("dod_id", "1234567890", "", "1234567890"),
        ("dod_id", "123456789", "DOD ID is exactly 10 digits.", "123456789"),
        ("dod_id", "12345678901", "DOD ID is exactly 10 digits.", "12345678901"),
        ("dod_id", "12345678ab", "DOD ID is exactly 10 digits.", "12345678ab"),
        ("mos", "", "", ""),
        ("mos", "11B", "", "11B"),
        ("mos", "35F", "", "35F"),
        ("mos", "155E", "", "155E"),
        ("mos", "153A", "", "153A"),
        ("mos", "11b", "", "11B"),
        ("mos", "1B", "MOS is 2-3 numbers then a letter, e.g. 11B or 155E.", "1B"),
        ("mos", "1155E", "MOS is 2-3 numbers then a letter, e.g. 11B or 155E.", "1155E"),
        ("mos", "11", "MOS is 2-3 numbers then a letter, e.g. 11B or 155E.", "11"),
        ("mos", "11BB", "MOS is 2-3 numbers then a letter, e.g. 11B or 155E.", "11BB"),
        ("last", "Smith", "", "Smith"),
        ("last", "O'Brien", "", "O'Brien"),
        ("last", "Walker-Leahy", "", "Walker-Leahy"),
        ("last", "Williams-White", "", "Williams-White"),
        ("last", "St. John", "", "St. John"),
        ("last", "Smith2", "Letters, spaces, hyphens and apostrophes only.", "Smith2"),
        ("last", "2Pac", "Letters, spaces, hyphens and apostrophes only.", "2Pac"),
        ("last", "", "", ""),
        ("first", "Jean-Luc", "", "Jean-Luc"),
        ("emergency_name", "Doe, Jane", "", "Doe, Jane"),
        ("spouse_dependents", "Jane Doe", "", "Jane Doe"),
        ("spouse_dependents", "2 kids", "Letters, spaces, hyphens and apostrophes only.", "2 kids"),
        ("next_of_kin", "Mary-Anne OBrien", "", "Mary-Anne OBrien"),
        ("clearance", "", "", ""),
        ("clearance", "Secret", "", "Secret"),
        ("clearance", "TS/SCI", "", "TS/SCI"),
        ("clearance", "Top Secret", "", "Top Secret"),
        ("clearance", "secret", "Choose a clearance from the list.", "Secret"),
        ("clearance", "Cosmic", "Choose a clearance from the list.", "Cosmic"),
        ("clearance", "TS-SCI", "Choose a clearance from the list.", "TS/SCI"),
        ("clearance", "ts", "Choose a clearance from the list.", "Top Secret"),
        ("clearance", "  TOP   SECRET  ", "Choose a clearance from the list.", "Top Secret"),
        ("dob", "", "", ""),
        ("dob", "1990-02-28", "", "1990-02-28"),
        ("dob", "1992-02-29", "", "1992-02-29"),
        ("dob", "1990-02-30", "Enter a valid date.", "1990-02-30"),
        ("dob", "1990-13-01", "Enter a valid date.", "1990-13-01"),
        ("dob", "90-01-01", "Enter a valid date.", "90-01-01"),
        ("dob", "1800-01-01", "Enter a valid date.", "1800-01-01"),
        ("ets_date", "2027-06-30", "", "2027-06-30"),
        ("medical_date", "2026-11-31", "Enter a valid date.", "2026-11-31"),
        ("weapons_qual", "", "", ""),
        ("weapons_qual", "[{\"weapon\":\"M4\",\"date\":\"2026-03-14\"}]", "", "[{\"weapon\":\"M4\",\"date\":\"2026-03-14\"}]"),
        ("weapons_qual", "[{\"weapon\":\"M4\",\"date\":\"\"},{\"weapon\":\"M9\",\"date\":\"2026-01-02\"}]", "", "[{\"weapon\":\"M4\",\"date\":\"\"},{\"weapon\":\"M9\",\"date\":\"2026-01-02\"}]"),
        ("weapons_qual", "[{\"weapon\":\"Trebuchet\",\"date\":\"\"}]", "Trebuchet is not on the weapons list.", "[{\"weapon\":\"Trebuchet\",\"date\":\"\"}]"),
        ("weapons_qual", "[{\"weapon\":\"M4\",\"date\":\"2026-02-30\"}]", "Enter a valid qualification date.", "[{\"weapon\":\"M4\",\"date\":\"2026-02-30\"}]"),
        ("weapons_qual", "[{\"weapon\":\"\",\"date\":\"\"}]", "(blank) is not on the weapons list.", "[{\"weapon\":\"\",\"date\":\"\"}]"),
        ("weapons_qual", "M4 qual 14MAR26", "", "M4 qual 14MAR26"),
        ("weapons_qual", "{\"weapon\":\"M4\"}", "", "{\"weapon\":\"M4\"}"),
        ("address", "123 Main St, Apt 4", "", "123 Main St, Apt 4"),
        ("section", "S2", "", "S2"),
        ("flags", "None", "", "None"),
        ("address_street", "123 Main St", "", "123 Main St"),
        ("address_street2", "Apt 4B", "", "Apt 4B"),
        ("address_city", "", "", ""),
        ("address_city", "Fort Walton Beach", "", "Fort Walton Beach"),
        ("address_city", "O'Fallon", "", "O'Fallon"),
        ("address_city", "Winston-Salem", "", "Winston-Salem"),
        ("address_city", "Apt 4", "Letters, spaces, hyphens and apostrophes only.", "Apt 4"),
        ("address_city", "90210", "Letters, spaces, hyphens and apostrophes only.", "90210"),
        ("address_state", "", "", ""),
        ("address_state", "FL", "", "FL"),
        ("address_state", "fl", "Choose a state from the list.", "FL"),
        ("address_state", "AE", "", "AE"),
        ("address_state", "XX", "Choose a state from the list.", "XX"),
        ("address_state", "Florida", "Choose a state from the list.", "Florida"),
        ("address_zip", "", "", ""),
        ("address_zip", "32547", "", "32547"),
        ("address_zip", "32547-1234", "", "32547-1234"),
        ("address_zip", "325471234", "ZIP is 5 digits, or 5+4 as 12345-6789.", "32547-1234"),
        ("address_zip", "3254", "ZIP is 5 digits, or 5+4 as 12345-6789.", "3254"),
        ("address_zip", "ABCDE", "ZIP is 5 digits, or 5+4 as 12345-6789.", "ABCDE"),
        ("profile_notes", String(repeating: "x", count: 300), "", String(repeating: "x", count: 300)),
        ("section", String(repeating: "x", count: 201), "Too long (max 200 characters).", String(repeating: "x", count: 201)),
    ]
    /// PERSON_DETAIL_GROUPS: "title: field=label, ..."
    static let detailGroups: [String] = [
        "Contact: phone=Phone, email=Email, address=Home address",
        "Emergency & family: emergency_name=Emergency contact, emergency_phone=Emergency phone, spouse_dependents=Spouse / dependents, next_of_kin=Next of kin",
        "Administrative: dod_id=DOD ID, dob=Date of birth, date_of_rank=Date of rank, mos=MOS, clearance=Clearance, ets_date=ETS date, section=Section / team",
        "Readiness: flags=Flags, medical_date=Medical, dental_date=Dental, weapons_qual=Weapons qual",
        "Notes: profile_notes=Notes",
    ]
    /// PROFILE_FIELD_IDS
    static let profileFields: [String] = [
        "phone",
        "email",
        "address",
        "emergency_name",
        "emergency_phone",
        "address_street",
        "address_street2",
        "address_city",
        "address_state",
        "address_zip",
        "spouse_dependents",
        "next_of_kin",
        "dod_id",
        "date_of_rank",
        "mos",
        "clearance",
        "ets_date",
        "section",
        "profile_notes",
        "flags",
        "medical_date",
        "dental_date",
        "weapons_qual",
        "dob",
    ]
    /// #dutyType's options
    static let dutyTypes: [String] = [
        "CQ",
        "Staff Duty",
        "Runner",
        "Driver",
    ]
    /// (value, formatPhone, phoneE164)
    static let phones: [(String, String, String)] = [
        ("", "", ""),
        ("3125550142", "(312) 555-0142", "+13125550142"),
        ("(312) 555-0142", "(312) 555-0142", "+13125550142"),
        ("1-312-555-0142", "(312) 555-0142", "+13125550142"),
        ("+1 312 555 0142", "(312) 555-0142", "+13125550142"),
        ("312-555-014", "312-555-014", ""),
        ("31255501425", "31255501425", ""),
        ("+44 20 7946 0958", "+44 20 7946 0958", "+442079460958"),
        ("+49 30 12345678", "+49 30 12345678", "+493012345678"),
        ("+351 912 345 678", "+351 912 345 678", "+351912345678"),
        ("+999 123 4567", "+999 123 4567", ""),
        ("+", "+", ""),
        ("DSN 312-555-0100", "DSN 312-555-0100", ""),
        ("312-555-0142 x204", "312-555-0142 x204", ""),
        ("555-0142", "555-0142", ""),
        (" 3125550142 ", "(312) 555-0142", "+13125550142"),
    ]
    /// (weapons_qual, weaponsText)
    static let weaponTexts: [(String, String)] = [
        ("", ""),
        ("[]", ""),
        ("[{\"weapon\":\"M4\",\"date\":\"2026-03-14\"},{\"weapon\":\"M9\",\"date\":\"\"}]", "M4 — 14MAR2026, M9"),
        ("[{\"weapon\":\"\",\"date\":\"2026-03-14\"}]", ""),
        ("M4 qual 14MAR26", "M4 qual 14MAR26"),
        ("[{\"weapon\":\"M4\"", "[{\"weapon\":\"M4\""),
        ("{\"weapon\":\"M4\"}", "{\"weapon\":\"M4\"}"),
    ]
    /// (weapon and date pairs, JSON.stringify)
    static let weaponRows: [([(String, String)], String)] = [
        ([("M4", "2026-03-14"), ("M240B", "")], "[{\"weapon\":\"M4\",\"date\":\"2026-03-14\"},{\"weapon\":\"M240B\",\"date\":\"\"}]"),
        ([("A \"b\" \\ /é", "")], "[{\"weapon\":\"A \\\"b\\\" \\\\ /é\",\"date\":\"\"}]"),
    ]
    /// (profile, addressText)
    static let addresses: [([String: String], String)] = [
        ([:], ""),
        (["address": " 12 Old Rd "], "12 Old Rd"),
        (["address": "12 Old Rd", "address_city": "Killeen"], "Killeen"),
        (["address_street": "100 Demo St", "address_street2": "Apt 2", "address_city": "Killeen", "address_state": "TX", "address_zip": "76544"], "100 Demo St, Apt 2\nKilleen, TX 76544"),
        (["address_street": "100 Demo St"], "100 Demo St"),
        (["address_state": "TX"], "TX"),
        (["address_zip": "76544", "address_street2": "Apt 2"], "Apt 2\n76544"),
    ]
    /// (day, n, addDaysStr)
    static let moves: [(String, Int, String)] = [
        ("2026-03-07", 1, "2026-03-08"),
        ("2026-12-31", 1, "2027-01-01"),
        ("2028-02-28", 1, "2028-02-29"),
        ("2027-02-28", 1, "2027-03-01"),
        ("2026-03-01", -1, "2026-02-28"),
        ("2026-01-01", 365, "2027-01-01"),
    ]
    /// (day, formatDateWithYear)
    static let years: [(String, String)] = [
        ("", ""),
        ("2026-03-14", "14MAR2026"),
        ("2026-12-01", "1DEC2026"),
    ]
}
