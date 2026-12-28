import XCTest
@testable import PlatoonCore

/// Full accountability: the `/api/checks` shapes and what the screen makes of
/// them. The report text is the server's and is not tested here.
final class FullAccountabilityTests: XCTestCase {
    private func decode<T: Decodable>(_ type: T.Type, _ json: String) throws -> T {
        try JSONDecoder().decode(type, from: Data(json.utf8))
    }

    private let summaryJSON = """
    {"id": 7, "unit_id": 3, "unit_name": "B Co", "title": "Holiday block leave",
     "started_by": "jsmith", "started_at": "2026-12-27 14:00:00",
     "closed_by": "", "closed_at": "", "open": true,
     "counts": {"total": 120, "accounted": 100, "help": 1, "unreached": 2, "pending": 17},
     "can_close": true, "can_delete": true}
    """

    private func entry(_ id: Int, _ unit: Int, _ rank: String, _ last: String, result: String = "pending",
                       status: String = "present", presentToday: Bool = false, unitName: String = "") -> CheckEntry {
        CheckEntry(personId: id, unitId: unit, unitName: unitName, rank: rank, last: last, first: "A", status: status,
                   result: result, presentToday: presentToday)
    }

    func testTheSpecsSummary() throws {
        let s = try decode(CheckSummary.self, summaryJSON)
        XCTAssertEqual(s.id, 7)
        XCTAssertEqual(s.unitName, "B Co")
        XCTAssertTrue(s.open)
        XCTAssertTrue(s.canDelete)
        XCTAssertEqual(s.counts.accountedFor, 101, "accounted + help")
        XCTAssertEqual(s.counts.toDo, 19)
        XCTAssertFalse(s.counts.isComplete)
        XCTAssertEqual(s.counts.percent, 84)
        XCTAssertEqual(s.name, "Holiday block leave")
    }

    func testTheSpecsDetail() throws {
        let d = try decode(CheckDetail.self, """
        {"check": \(summaryJSON),
         "entries": [{"person_id": 41, "unit_id": 5, "unit_name": "1st PLT",
           "rank": "SGT", "last": "Doe", "first": "John",
           "status": "leave", "from_date": "2026-12-20", "to_date": "2027-01-03", "detail": "",
           "result": "pending", "method": "", "note": "",
           "marked_by": "", "marked_at": "", "present_today": false}],
         "partial": true, "report": "FULL ACCOUNTABILITY\\nB Co"}
        """)
        XCTAssertTrue(d.partial)
        XCTAssertEqual(d.report, "FULL ACCOUNTABILITY\nB Co")
        let e = try XCTUnwrap(d.entries.first)
        XCTAssertEqual(e.id, 41)
        XCTAssertEqual(e.toDate, "2027-01-03")
        XCTAssertEqual(checkStatusContext(e), "Leave · to 3JAN")
    }

    func testMissingAndOddFieldsAreReadCarefully() throws {
        let s = try decode(CheckSummary.self, #"{"id": 1, "closed_at": "2026-12-27 15:30:00"}"#)
        XCTAssertFalse(s.open, "closed_at decides when open is missing")
        XCTAssertFalse(s.canClose)
        XCTAssertFalse(s.canDelete, "never offered unless the server says so")
        XCTAssertEqual(s.counts, CheckCounts())
        XCTAssertEqual(s.name, "Full accountability")
        let e = try decode(CheckEntry.self, #"{"person_id": 2, "result": "done?", "unit_id": null}"#)
        XCTAssertEqual(e.result, "pending", "an unknown result is still to do")
        XCTAssertEqual(e.unitId, 0)
        XCTAssertFalse(e.presentToday)
        let list = try decode(CheckList.self, #"{"open": []}"#)
        XCTAssertNil(list.current)
        XCTAssertEqual(list.history, [])
    }

    func testAMarkIsWhatTheServerTakes() throws {
        let long = String(repeating: "x", count: 250)
        let mark = CheckMark(personId: 4, result: "help", method: "phone", note: "  \(long)  ")
        XCTAssertEqual(mark.note.count, CHECK_NOTE_MAX_LEN)
        XCTAssertEqual(mark.method, "phone")
        let clear = CheckMark(personId: 4, result: "pending", method: "phone", note: "kept?")
        XCTAssertEqual(clear.method, "", "pending clears the method")
        XCTAssertEqual(clear.note, "", "and the note")
        XCTAssertEqual(CheckMark(personId: 4, result: "accounted", method: "carrier pigeon").method, "")
        let json = try JSONSerialization.jsonObject(with: JSONEncoder().encode(CheckMarks(marks: [mark]))) as? [String: Any]
        let first = (json?["marks"] as? [[String: Any]])?.first
        XCTAssertEqual(first?["person_id"] as? Int, 4)
        XCTAssertEqual(first?["result"] as? String, "help")
        XCTAssertEqual(CheckStart(unitId: 1, title: String(repeating: "t", count: 90)).title.count, CHECK_TITLE_MAX_LEN)
    }

    func testFilters() {
        let all = [entry(1, 1, "SGT", "A"), entry(2, 1, "SGT", "B", result: "unreached"),
                   entry(3, 1, "SGT", "C", result: "help"), entry(4, 1, "SGT", "D", result: "accounted")]
        XCTAssertEqual(all.filter(CheckFilter.toDo.includes).map(\.id), [1, 2])
        XCTAssertEqual(all.filter(CheckFilter.help.includes).map(\.id), [3])
        XCTAssertEqual(all.filter(CheckFilter.accounted.includes).map(\.id), [4])
        XCTAssertEqual(CheckFilter.all.count(all), 4)
        XCTAssertEqual(CheckCounts(all), CheckCounts(total: 4, accounted: 1, help: 1, unreached: 1, pending: 1))
    }

    func testSearch() {
        var e = entry(1, 2, "SGT", "Doe", unitName: "1st PLT")
        e.note = "Flat tire in Waco"
        XCTAssertTrue(matchesCheckSearch(e, "sgt doe"))
        XCTAssertTrue(matchesCheckSearch(e, "1st"))
        XCTAssertTrue(matchesCheckSearch(e, "waco"))
        XCTAssertFalse(matchesCheckSearch(e, "doe smith"))
        XCTAssertTrue(matchesCheckSearch(e, ""))
    }

    func testGroupsFollowTheTreeAndRank() {
        let entries = [entry(1, 3, "SPC", "Zed", unitName: "1st Squad"), entry(2, 1, "SGT", "Young", unitName: "HQ"),
                       entry(3, 3, "SSG", "Able", unitName: "1st Squad"), entry(4, 9, "PVT", "X", unitName: "Gone"),
                       entry(5, 8, "PVT", "Y", unitName: "Another")]
        let groups = checkGroups(entries, order: [1: 0, 2: 1, 3: 2])
        XCTAssertEqual(groups.map(\.unitId), [1, 3, 8, 9], "tree order, then the unknown by name")
        XCTAssertEqual(groups[1].entries.map(\.last), ["Able", "Zed"], "senior first")
    }

    func testStatusContext() {
        var e = entry(1, 1, "SGT", "Doe")
        XCTAssertEqual(checkStatusContext(e), "Unaccounted on today\u{2019}s roster", "nobody has said they are present")
        e.presentToday = true
        XCTAssertEqual(checkStatusContext(e), "Present, marked today")
        e = CheckEntry(personId: 1, unitId: 1, status: "tdy", fromDate: "2026-12-01", detail: "Airborne School")
        XCTAssertEqual(checkStatusContext(e), "TDY · since 1DEC · Airborne School")
        e = CheckEntry(personId: 1, unitId: 1, status: "late", fromDate: "2026-12-27", toDate: "2026-12-27")
        XCTAssertEqual(checkStatusContext(e), "Late", "a same-day state has no dates")
    }

    func testMarkContext() {
        var e = entry(1, 1, "SGT", "Doe", result: "help")
        e.method = "phone"; e.note = "flat tire in Waco"; e.markedBy = "jsmith"; e.markedAt = "2026-12-27 15:12:09"
        XCTAssertEqual(checkMarkContext(e), "Phone · flat tire in Waco · jsmith 1512")
        XCTAssertEqual(checkMarkContext(entry(2, 1, "SGT", "B")), "")
    }

    func testFormationMarks() {
        let entries = [entry(1, 1, "SGT", "A", presentToday: true), entry(2, 1, "SGT", "B", result: "unreached", presentToday: true),
                       entry(3, 1, "SGT", "C"), entry(4, 1, "SGT", "D", presentToday: true)]
        XCTAssertEqual(checkFormationPeople(entries), [1, 4], "only those not checked yet")
        let marks = checkFormationMarks(entries, asked: [1, 4])
        XCTAssertEqual(marks.map(\.personId), [1, 4])
        XCTAssertEqual(Set(marks.map(\.seenResult)), ["pending"])
        // Another leader reached 1 behind the question; 3 was never asked about.
        var later = entries
        later[0].result = "help"
        later[2].presentToday = true
        XCTAssertEqual(checkFormationMarks(later, asked: [1, 4]).map(\.personId), [4])
        XCTAssertEqual(checkFormationDone(marked: 1, asked: 2), "1 marked accounted for. 1 changed by another leader was left alone.")
        XCTAssertEqual(checkFormationDone(marked: 9, asked: 9), "9 marked accounted for.")
        XCTAssertEqual(checkFormationDone(marked: 0, asked: 3), "Nobody marked. 3 changed by another leader were left alone.")
        XCTAssertEqual(Set(marks.map(\.method)), ["formation"])
        XCTAssertEqual(Set(marks.map(\.result)), ["accounted"])
        let many = (0..<1201).map { CheckMark(personId: $0, result: "accounted") }
        XCTAssertEqual(checkMarkBatches(many).map(\.count), [500, 500, 201])
        XCTAssertEqual(checkMarkBatches([]).count, 0)
    }

    func testAMarkSaysWhatItsSenderSaw() throws {
        let sent = try JSONSerialization.jsonObject(with: JSONEncoder().encode(
            CheckMark(personId: 7, result: "accounted", method: "phone", seen: "unreached"))) as? [String: Any]
        XCTAssertEqual(sent?["seen_result"] as? String, "unreached")

        let body = Data("""
        {"error": "mark_changed", "message": "Another leader has changed this since.", "report": "R",
         "entries": [{"person_id": 7, "unit_id": 1, "rank": "SFC", "last": "Adams", "result": "help", "marked_by": "pltldr"}]}
        """.utf8)
        let changed = try JSONDecoder().decode(CheckMarkChanged.self, from: body)
        XCTAssertEqual(changed.report, "R")
        XCTAssertEqual(checkChangedText(changed.entries), "pltldr just changed SFC Adams to Needs help")
        XCTAssertEqual(checkChangedText(changed.entries + [entry(8, 1, "SGT", "B")]), "pltldr just changed SFC Adams to Needs help, and 1 more")
        XCTAssertEqual(checkChangedText([entry(8, 1, "SGT", "B")]), "Another leader just changed SGT B to Pending", "a cleared mark has no name on it")
        XCTAssertEqual(try JSONDecoder().decode(APIErrorBody.self, from: body).message, "Another leader has changed this since.")
        // A server without the report in its answer.
        let old = try JSONDecoder().decode(CheckMarksReply.self, from: Data(#"{"check": {"id": 1}, "entries": []}"#.utf8))
        XCTAssertNil(old.report)
    }

    /// A lost answer about a note says "saved" only when the note is there.
    func testWhetherAMarkIsThereIsMoreThanItsResult() {
        let mark = CheckMark(personId: 7, result: "help", method: "phone", note: " Needs a ride ")
        XCTAssertTrue(checkEntryHolds(CheckEntry(personId: 7, unitId: 1, result: "help", method: "phone", note: "Needs a ride"), mark))
        XCTAssertFalse(checkEntryHolds(CheckEntry(personId: 7, unitId: 1, result: "help", method: "phone", note: ""), mark))
        XCTAssertFalse(checkEntryHolds(CheckEntry(personId: 7, unitId: 1, result: "help", method: "text", note: "Needs a ride"), mark))
        XCTAssertFalse(checkEntryHolds(CheckEntry(personId: 8, unitId: 1, result: "help", method: "phone", note: "Needs a ride"), mark))
        XCTAssertTrue(matchesCheckSearch(CheckEntry(personId: 1, unitId: 1, last: "Doe", detail: "Dallas"), "dallas"))
    }
}
