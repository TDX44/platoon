import XCTest
@testable import PlatoonCore

/// render()'s section lists, dashAwayRow()'s content, and what the tick may do.
final class RosterSectionsTests: XCTestCase {
    let today = "2026-03-17"

    private func p(_ id: Int, _ rank: String, _ last: String, _ status: String = "present", from: String = "",
                   to: String = "", present: String = "", notes: String = "", events: [Absence] = []) -> Person {
        Person(id: id, rank: rank, last: last, first: "Test", status: status, notes: notes, fromDate: from,
               toDate: to, presentDate: present, scheduledEvents: events)
    }

    func testSectionsAndTheirOrder() {
        let s = rosterSections([
            p(1, "SPC", "Able"), p(2, "SGT", "Baker"),                                       // unaccounted
            p(3, "PFC", "Clay", present: today), p(4, "SFC", "Dunn", present: today),        // present
            p(5, "SPC", "Other", "other", from: today, to: today),
            p(6, "SPC", "Tdy", "tdy", from: today, to: "2026-04-01"),
            p(7, "SGT", "LeaveLong", "leave", from: today, to: "2026-03-30"),
            p(8, "PVT", "PassSoon", "pass", from: today, to: "2026-03-18"),
            p(9, "SPC", "Excused", "excused", from: today, to: today),
            p(10, "SPC", "Late", "late", from: today, to: today),
            p(11, "SGT", "OpenLeave", "leave", from: today),
            p(12, "PVT", "Ftr", "ftr", from: today),
        ], today: today)
        XCTAssertEqual(s.unaccounted.map(\.id), [2, 1], "rank order")
        XCTAssertEqual(s.present.map(\.id), [4, 3])
        // Late first, then excused, then leave and pass together by end date
        // (open-ended last), TDY, other.
        XCTAssertEqual(s.away.map(\.id), [10, 9, 8, 7, 11, 6, 5])
        XCTAssertEqual(s.ftr.map(\.id), [12])
        XCTAssertEqual(s.scheduled, [])
    }

    func testAPresentMarkFromYesterdayIsUnaccounted() {
        let s = rosterSections([p(1, "SPC", "Able", present: "2026-03-16")], today: today)
        XCTAssertEqual(s.unaccounted.count, 1)
        XCTAssertEqual(s.present.count, 0)
    }

    func testNobodyIsEverDropped() {
        let people = ["", "quarters", "present", "ftr", "late"].enumerated().map { p($0.offset, "SPC", "X\($0.offset)", $0.element) }
        let s = rosterSections(people, today: today)
        XCTAssertEqual(s.unaccounted.count + s.present.count + s.away.count + s.ftr.count, people.count)
        XCTAssertEqual(s.away.map(\.id), [4, 0, 1])
    }

    func testScheduledListsOnlyWhatIsStillToCome() {
        let active = Absence(id: 1, personId: 1, status: "leave", state: "active")
        let ahead = Absence(id: 2, personId: 2, status: "tdy", fromDate: "2026-04-01", state: "scheduled")
        let s = rosterSections([p(1, "SPC", "Away", "leave", events: [active]), p(2, "SPC", "Soon", events: [ahead])], today: today)
        XCTAssertEqual(s.scheduled.map(\.id), [2])
        XCTAssertEqual(s.unaccounted.map(\.id), [2], "and still unaccounted for today")
    }

    func testSearch() {
        let boone = p(1, "SGT", "Boone", notes: "Ranger School")
        for term in ["", "  ", "boone", "BOO", "sgt", "sgt boone", "boone sgt", "test", "ranger"] {
            XCTAssertTrue(matchesRosterSearch(boone, term), term)
        }
        for term in ["ssg", "sgt clay", "zz"] { XCTAssertFalse(matchesRosterSearch(boone, term), term) }
    }

    func testAwayDetail() {
        let leave = awayDetail(p(1, "SPC", "A", "leave", from: "2026-03-10", to: "2026-03-24", notes: "Paternity"), today: today)
        XCTAssertEqual(leave, AwayDetail(notes: "Paternity", range: "10MAR – 24MAR", returningToday: false))
        XCTAssertTrue(awayDetail(p(1, "SPC", "A", "pass", from: "2026-03-14", to: today), today: today).returningToday)
        // Same-day states: the reason stands alone.
        let excused = awayDetail(p(1, "SPC", "A", "excused", from: today, to: today, notes: "Sick call"), today: today)
        XCTAssertEqual(excused, AwayDetail(notes: "Sick call", range: "", returningToday: false))
        XCTAssertEqual(absenceRange(from: "2026-03-10", to: ""), "from 10MAR")
        XCTAssertEqual(absenceRange(from: "", to: "2026-03-10"), "until 10MAR")
        XCTAssertEqual(absenceRange(from: "", to: ""), "")
        XCTAssertEqual(absenceRange(from: "2026-03-10", to: "2026-03-10"), "10MAR")
    }

    func testWhatTheTickMayDo() {
        XCTAssertEqual(markPresentPlan(p(1, "SPC", "A"), today: today), .guarded)
        XCTAssertEqual(markPresentPlan(p(1, "SPC", "A", present: today), today: today), .alreadyPresent)
        XCTAssertEqual(markPresentPlan(p(1, "SPC", "A", "late"), today: today), .arrived)
        // The website's rule (`markPresent`): it asks when there are days left to lose.
        for status in ["leave", "pass", "tdy", "other"] {
            for to in ["", "2099-01-01"] {
                XCTAssertEqual(markPresentPlan(p(1, "SPC", "A", status, from: "2026-03-01", to: to), today: today), .endsAbsence, "\(status) \(to)")
            }
            XCTAssertEqual(markPresentPlan(p(1, "SPC", "A", status, from: "2026-03-01", to: today), today: today), .arrived, "\(status) over today")
        }
        for status in ["excused", "ftr", "", "quarters"] {
            XCTAssertEqual(markPresentPlan(p(1, "SPC", "A", status), today: today), .arrived, status)
        }
    }

    func testLabels() {
        XCTAssertEqual(personLabel(p(1, "SGT", "Boone")), "SGT Boone")
        XCTAssertEqual(personLabel(p(1, "", "Boone")), "Boone")
        XCTAssertEqual(statusLabel("tdy"), "TDY")
        XCTAssertEqual(statusLabel(""), "Unknown")
        XCTAssertEqual(statusLabel("quarters"), "quarters")
    }

    func testAPutReplyIsARowAndMaybeASkip() throws {
        let row = #"{"id": 7, "rank": "SGT", "last": "Boone", "status": "leave", "from_date": "2026-03-10", "skipped": true, "skip_reason": "away"}"#
        let r = try JSONDecoder().decode(PersonReply.self, from: Data(row.utf8))
        XCTAssertEqual(r.person.status, "leave")
        XCTAssertTrue(r.skipped)
        XCTAssertEqual(r.skipReason, "away")
        let plain = try JSONDecoder().decode(PersonReply.self, from: Data(#"{"id": 7}"#.utf8))
        XCTAssertFalse(plain.skipped)
    }

    func testTDYListsKeepTheirOrder() throws {
        let s = try JSONDecoder().decode(UnitSettings.self, from: Data(#"{"tdy_schools": ["Zulu", "Alpha"], "unit_name": "x"}"#.utf8))
        XCTAssertEqual(s.tdySchools, ["Zulu", "Alpha"])
        XCTAssertEqual(s.tdyLocations, [])
    }
}
