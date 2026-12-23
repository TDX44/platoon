#if DEBUG
import Foundation
import PlatoonCore

/// The invented company. No name here belongs to anybody.
enum DemoData {
    enum Roster: String { case company, single, empty }

    static func units(_ roster: Roster) -> [OrgUnit] {
        switch roster {
        case .company:
            return [
                OrgUnit(id: 1, kind: "company", name: "Demo Company", slug: "demo"),
                OrgUnit(id: 2, parentId: 1, kind: "platoon", name: "1st Platoon", slug: "1st"),
                OrgUnit(id: 3, parentId: 2, kind: "squad", name: "1st Squad", slug: "1st-1"),
                OrgUnit(id: 4, parentId: 2, kind: "squad", name: "2nd Squad", slug: "1st-2"),
                OrgUnit(id: 5, parentId: 1, kind: "platoon", name: "2nd Platoon", slug: "2nd"),
                OrgUnit(id: 6, parentId: 1, kind: "section", name: "Headquarters Section", slug: "hq"),
                OrgUnit(id: 7, parentId: 1, kind: "platoon", name: "3rd Platoon", slug: "3rd"),
            ]
        case .single: return [OrgUnit(id: 1, kind: "squad", name: "Demo Squad", slug: "demo")]
        case .empty: return [OrgUnit(id: 1, kind: "platoon", name: "Demo Platoon", slug: "demo")]
        }
    }

    /// (rank, last, first, unit). 3rd Platoon stays empty.
    private static let names: [(String, String, String, Int)] = [
        ("CPT", "Alderwick", "Morgan", 1), ("1SG", "Brandt-Example", "Casey", 1),
        ("2LT", "Calloway", "Riley", 2), ("SFC", "Dunmore", "Jordan", 2),
        ("SSG", "Eastvale", "Taylor", 3), ("SGT", "Fairmount", "Quinn", 3), ("SPC", "Greystone", "Avery", 3),
        ("SPC", "Hollowell", "Reese", 3), ("PFC", "Ironwood", "Skyler", 3), ("PV2", "Juniper", "Rowan", 3),
        ("SSG", "Kingsford", "Emerson", 4), ("SGT", "Larkspur", "Finley", 4), ("CPL", "Marlowe", "Hayden", 4),
        ("SPC", "Northgate", "Parker", 4), ("PFC", "Oakhurst", "Sawyer", 4),
        ("1LT", "Pemberton", "Drew", 5), ("SFC", "Quillfeather", "Blake", 5), ("SGT", "Ravenscroft-Featherstonehaugh", "Alexandria", 5),
        ("SPC", "Stonebridge", "Jamie", 5), ("SPC", "Thornbury", "Kendall", 5), ("PFC", "Underhill", "Logan", 5),
        ("PVT", "Vantage", "Micah", 5), ("SGT", "Westbrook", "Peyton", 6), ("SPC", "Yarrow", "Remy", 6),
    ]

    static func people(_ roster: Roster) -> [Person] {
        guard roster != .empty else { return [] }
        return names.enumerated()
            .map { i, n in Person(id: 101 + i, rank: n.0, last: n.1, first: n.2, unitId: roster == .single ? 1 : n.3) }
            .prefix(roster == .single ? 8 : names.count)
            .map { $0 }
    }

    /// (last name, status, start, end, notes, location, series): days from
    /// today, end nil for open-ended.
    static let absences: [(String, String, Int, Int?, String, String, String?)] = [
        ("Dunmore", "leave", -4, 9, "Family visit", "", nil),
        ("Eastvale", "tdy", -10, 18, "Advanced Leader Course - Fort Example", "", nil),
        ("Hollowell", "late", 0, 0, "", "", nil),
        ("Ironwood", "excused", 0, 0, "Dental appointment", "", nil),
        ("Marlowe", "pass", -2, 0, "", "", nil),
        ("Oakhurst", "other", -1, 2, "Quarters", "", nil),
        ("Vantage", "ftr", -1, nil, "No answer at quarters", "", nil),
        ("Thornbury", "tdy", -3, 11, "Airborne School", "Fort Sample", nil),
        ("Fairmount", "leave", 12, 26, "", "", nil),
        ("Greystone", "excused", 2, 2, "Medical appointment", "", String(repeating: "a1", count: 16)),
        ("Greystone", "excused", 9, 9, "Medical appointment", "", String(repeating: "a1", count: 16)),
        ("Greystone", "excused", 16, 16, "Medical appointment", "", String(repeating: "a1", count: 16)),
        ("Greystone", "leave", -60, -50, "", "", nil),
        ("Greystone", "late", -20, -20, "", "", nil),
    ]

    /// Already marked today.
    static let marked: Set<String> = ["Alderwick", "Calloway", "Kingsford", "Pemberton", "Westbrook", "Yarrow",
                                      "Quillfeather", "Northgate", "Stonebridge"]
    static let skipsFormation: Set<String> = ["Yarrow", "Brandt-Example"]

    /// (days from today, duty, last name, notes). Somebody on leave has duty
    /// today; that is what the warning is for.
    static let duties: [(Int, String, String, String)] = [
        (0, "CQ", "Larkspur", "0600 to 0600"), (0, "CQ", "Dunmore", ""), (0, "Runner", "Northgate", ""),
        (1, "Staff Duty", "Kingsford", ""), (1, "Driver", "Stonebridge", "Bring the logbook"),
    ]

    /// What each of these has besides an email, an MOS and a 555-01xx number:
    /// every shape the profile has to cope with.
    static let profiles: [String: [String: String]] = [
        "Fairmount": [
            "address_street": "100 Example Street", "address_street2": "Apt 2", "address_city": "Sampleton", "address_state": "TX",
            "address_zip": "76500", "emergency_name": "Robin Fairmount", "emergency_phone": "+44 20 7946 0123",
            "spouse_dependents": "", "next_of_kin": "Robin Fairmount", "dod_id": "0000000101", "dob": "1994-02-28", "date_of_rank": "2024-06-01",
            "clearance": "Secret", "ets_date": "2028-05-31", "section": "Alpha Team", "medical_date": "2026-08-14", "dental_date": "2026-09-02",
            "weapons_qual": #"[{"weapon":"M4","date":"2026-03-14"},{"weapon":"M249","date":""}]"#,
            "profile_notes": "Prefers a text before 0900.",
        ],
        // From before addresses had parts and weapons were a list.
        "Greystone": ["address": "12 Placeholder Road, Sampleton", "weapons_qual": "M4 expert, spring range", "phone": "DSN 312-555-0100",
                      "clearance": "Yankee White", "date_of_rank": "early 2025"],
        "Larkspur": ["phone": "+44 20 7946 0958"],
        "Juniper": ["phone": ""],
        "Kingsford": ["phone": "254-555-0110 x204"],
    ]

    /// Deliberately not alphabetical: the app must keep the unit's order.
    static let schools = ["Basic Leader Course", "Air Assault School", "Airborne School", "Advanced Leader Course"]
    static let locations = ["Fort Sample", "Camp Placeholder", "Fort Example"]
}
#endif
