import XCTest
@testable import PlatoonCore

/// The directory, availability, duty, notification and quick add rules. The
/// expected values with a JS function behind them are in JSExpected.
final class DailyTests: XCTestCase {
    private func decode<T: Decodable>(_ type: T.Type, _ json: String) throws -> T {
        try JSONDecoder().decode(type, from: Data(json.utf8))
    }

    // MARK: - Dates

    func testDatesAgreeWithTheJS() {
        for (day, n, want) in JSExpected.moves { XCTAssertEqual(addDays(day, n), want) }
        for (day, want) in JSExpected.years { XCTAssertEqual(formatDateWithYear(day), want) }
        XCTAssertEqual(formatDateWithYear("spring 2026"), "spring 2026", "text that is no date is shown, not dropped")
        XCTAssertEqual(addDays("nope", 1), "")
        XCTAssertEqual(daysBetween("2026-03-07", "2026-03-09"), 2, "across a clock change")
        XCTAssertEqual(daysBetween("2026-03-09", "2026-03-07"), -2)
    }

    func testDayRanges() {
        XCTAssertEqual(dayRanges(["2026-12-24"]), "24DEC")
        XCTAssertEqual(dayRanges(["2026-12-26", "2026-12-24", "2026-12-25", "2026-12-31", "2027-01-01"]), "24DEC – 26DEC, 31DEC – 1JAN")
        XCTAssertEqual(dayRanges([]), "")
    }

    // MARK: - Directory

    func testPhonesAgreeWithTheJS() {
        for (raw, shown, e164) in JSExpected.phones {
            XCTAssertEqual(formatPhone(raw.jsTrimmed), shown.jsTrimmed, raw)
            XCTAssertEqual(phoneE164(raw), e164, raw)
            switch phoneUse(raw) {
            case .none: XCTAssertEqual(raw, "")
            case .dial(let text, let number): XCTAssertEqual([text, number], [shown, e164])
            case .text(let text): XCTAssertEqual(text, raw.jsTrimmed); XCTAssertEqual(e164, "")
            }
        }
    }

    private let rows = """
    [{"id":2,"rank":"SGT","last":"boone","first":"Riley","status":"leave","from_date":"2026-03-10","to_date":"2026-03-20",
      "unit_id":11,"dod_id":"1234567890","dob":"1990-01-01","mos":"11B","phone":"3125550142","next_absence":null},
     {"id":1,"rank":"SPC","last":"Adams","first":"","status":"present","from_date":"","to_date":"","unit_id":12,"dod_id":"",
      "dob":"","mos":"68W","phone":null,"next_absence":{"person_id":1,"status":"tdy","from_date":"2026-04-01","to_date":""}}]
    """

    func testDirectoryRows() throws {
        let list = try decode([DirectoryEntry].self, rows).jsSorted(directorySort)
        XCTAssertEqual(list.map(\.last), ["Adams", "boone"], "by last name, case ignored")
        XCTAssertEqual(list[0].next?.fromDate, "2026-04-01")
        XCTAssertEqual(list[0].phone, "")
        XCTAssertNil(list[1].next)
        XCTAssertEqual(fullLabel(list[1]), "SGT boone, Riley")
        XCTAssertFalse(String(describing: list).contains("1234567890"), "the DOD ID is not kept")
        XCTAssertFalse(String(describing: list).contains("1990"), "nor is the date of birth")
    }

    func testDirectorySearch() throws {
        let list = try decode([DirectoryEntry].self, rows)
        func hits(_ term: String) -> [Int] { list.filter { matchesDirectorySearch($0, term) }.map(\.id) }
        XCTAssertEqual(hits(""), [2, 1])
        XCTAssertEqual(hits("68w"), [1])
        XCTAssertEqual(hits("sgt BOONE"), [2])
        XCTAssertEqual(hits("sgt adams"), [])
    }

    // MARK: - Availability

    func testAQuestionStaysInsideWhatTheServerTakes() {
        var q = AvailabilityQuestion(from: "2026-03-10", to: "2026-03-12")
        XCTAssertEqual(q.span, 3)
        q.setFrom("2026-03-13")
        XCTAssertEqual(q.to, "", "an end left behind the start goes")
        q.setTo("2027-03-14")
        XCTAssertEqual(q.to, "", "367 days")
        q.setTo(q.lastDay)
        XCTAssertEqual(q.span, 366)
        q.setTo("2026-03-13")
        XCTAssertEqual(q.span, 1, "the same day is one day")
        XCTAssertEqual(AvailabilityQuestion.quick(today: "2026-12-28").map { "\($0.label) \($0.question.from) \($0.question.to)" },
                       ["Today 2026-12-28 ", "Tomorrow 2026-12-29 ", "Next 7 days 2026-12-28 2027-01-03"])
    }

    func testSomebodyOutForPartOfTheRangeIsNotFree() throws {
        let a = try decode(Availability.self, """
        {"unit":{"id":10},"date":"2026-03-10","to":"2026-03-14","span":5,
         "available":[{"id":1,"rank":"SPC","last":"Zed","first":"A"},{"id":2,"rank":"SFC","last":"Boone","first":"B"}],
         "unavailable":[
          {"id":3,"rank":"SGT","last":"Part","first":"","status":"leave","from_date":"2026-03-12","to_date":"2026-03-13","notes":"",
           "location":"","days":["2026-03-10","2026-03-12","2026-03-13"],"whole_range":false},
          {"id":4,"rank":"SGT","last":"All","first":"","status":"tdy","from_date":"2026-03-01","to_date":"","notes":"x","location":"",
           "days":["2026-03-10","2026-03-11","2026-03-12","2026-03-13","2026-03-14"],"whole_range":true}]}
        """)
        XCTAssertEqual(a.available.map(\.last), ["Boone", "Zed"], "senior first")
        XCTAssertEqual(a.partly.map(\.last), ["Part"])
        XCTAssertEqual(a.away.map(\.last), ["All"])
        XCTAssertTrue(a.partly[0].hasAnotherAbsence, "10 March is not the leave's")
        XCTAssertFalse(a.away[0].hasAnotherAbsence)
    }

    func testAnAnswerWithoutItsListsIsNotNobody() {
        XCTAssertThrowsError(try decode(Availability.self, #"{"date":"2026-03-10","to":"2026-03-10","span":1,"available":[]}"#))
    }

    // MARK: - Duty

    func testDuty() throws {
        XCTAssertEqual(DUTY_TYPES, JSExpected.dutyTypes)
        XCTAssertEqual(dutyNotesCut(String(repeating: "é", count: 201)).count, 200)
        let e = try decode(DutyEntry.self, """
        {"id":4,"date":"2026-03-10","unit_id":11,"duty_type":"CQ","person_id":null,"rank":"SGT","last":"Boone","first":"Riley",
         "notes":null,"conflict":{"status":"leave","from_date":"2026-03-10","to_date":"","label":"on leave 10MAR"}}
        """)
        XCTAssertEqual(e.name, "SGT Boone, Riley", "still named after they left the unit")
        XCTAssertEqual(e.conflict?.label, "on leave 10MAR")
        XCTAssertEqual(DutyEntry(id: 1, date: "", unitId: nil, dutyType: "CQ", personId: nil).name, "Unassigned")
        let body = try JSONEncoder().encode(DutyBulk(unitId: 11, entries: [.init(date: "2026-03-10", dutyType: "CQ", personId: 3, notes: " x ")]))
        let json = try XCTUnwrap(JSONSerialization.jsonObject(with: body) as? [String: Any])
        XCTAssertEqual(json["unit_id"] as? Int, 11)
        XCTAssertEqual((json["entries"] as? [[String: Any]])?.first?["notes"] as? String, "x")
    }

    // MARK: - Notifications

    func testNotificationChanges() throws {
        let first = NotificationChange(accountabilityEnabled: true, digestTime: "05:00")
        let both = first.then(NotificationChange(accountabilityEnabled: false))
        XCTAssertEqual(both, NotificationChange(accountabilityEnabled: false, digestTime: "05:00"), "the last tap wins")
        XCTAssertEqual(NotificationPrefs().applying(both).digestTime, "05:00")
        let sent = try JSONSerialization.jsonObject(with: JSONEncoder().encode(NotificationChange(digestEnabled: true))) as? [String: Bool]
        XCTAssertEqual(sent, ["digest_enabled": true], "only what changed is sent")
        XCTAssertTrue(NotificationChange().isEmpty)
    }

    func testClockTimeIs24HourOnTheWire() throws {
        for time in ["00:00", "02:30", "12:05", "23:59"] {
            XCTAssertEqual(ClockTime.string(try XCTUnwrap(ClockTime.date(time))), time)
        }
        for bad in ["24:00", "9:00", "09:60", "", "9 AM"] { XCTAssertNil(ClockTime.date(bad), bad) }
    }

    // MARK: - Quick add

    func testQuickAddText() {
        XCTAssertEqual(quickAddProblem("  \n"), "Type what is happening first.")
        XCTAssertNil(quickAddProblem(String(repeating: "x", count: 1000) + "  "))
        XCTAssertEqual(quickAddProblem(String(repeating: "x", count: 1002)), "2 characters too long. Keep it under 1000.")
    }

    func testAProposalIsReadCarefully() throws {
        let p = try decode(QuickProposal.self, """
        {"person_id":null,"name":"Boundy","status":"vacation","from_date":"soon","to_date":"2026-02-30","school":null,"question":"Who?"}
        """)
        XCTAssertNil(p.personId)
        XCTAssertEqual([p.status, p.fromDate, p.toDate, p.school, p.question], ["", "", "", "", "Who?"])
    }

    func testAProposalFillsTheForm() {
        let today = "2026-03-17"
        let tdy = AbsenceDraft(proposal: .init(personId: 1, name: "Boone", status: "tdy", fromDate: "2027-01-01", toDate: "2027-01-14",
                                               school: "Live aircraft", location: "Fort Bliss"), today: today)
        XCTAssertNil(tdy.problem(today: today))
        XCTAssertEqual(tdy.payload(today: today).fromDate, "2027-01-01")

        // No start: a blank one would be booked as today.
        var unclear = AbsenceDraft(proposal: .init(personId: 1, name: "", status: "leave", toDate: "2026-04-01"), today: today)
        XCTAssertEqual(unclear.problem(today: today), "Pick a start date.")
        unclear.setFrom(today)
        XCTAssertNil(unclear.problem(today: today))

        // An appointment on Friday stays on Friday; one this morning is today's.
        let friday = AbsenceDraft(proposal: .init(personId: 1, name: "", status: "excused", fromDate: "2026-03-20", reason: "Dental"), today: today)
        XCTAssertFalse(friday.datesFixedToToday(today))
        XCTAssertEqual(friday.payload(today: today).fromDate, "2026-03-20")
        XCTAssertEqual(friday.payload(today: today).notes, "Dental")
        let now = AbsenceDraft(proposal: .init(personId: 1, name: "", status: "late", fromDate: today), today: today)
        XCTAssertTrue(now.datesFixedToToday(today))
        // Changed to another status by hand, late is today's as always.
        var changed = tdy
        changed.status = "late"
        XCTAssertTrue(changed.datesFixedToToday(today))
    }
}
