import XCTest
@testable import PlatoonCore

/// Quick mark: the `/read-list` shapes, and what a match means once it is back
/// (`quickMarkSort()` and `quickMarkResultHtml()` in index.html).
final class QuickMarkTests: XCTestCase {
    private func entry(_ id: Int, _ rank: String, _ last: String, _ result: String = "pending", note: String = "",
                       by: String = "", at: String = "") -> CheckEntry {
        CheckEntry(personId: id, unitId: 1, rank: rank, last: last, first: "A", result: result, note: note, markedBy: by, markedAt: at)
    }

    func testWhatIsSent() throws {
        let body = try JSONSerialization.jsonObject(with: JSONEncoder().encode(
            QuickMarkRequest(text: "  SGT Smith\n", image: Data([1, 2, 3])))) as? [String: String]
        XCTAssertEqual(body, ["text": "SGT Smith", "image": "AQID"])
        XCTAssertEqual(QuickMarkRequest(text: "x", image: nil).image, "")
    }

    func testWhatCantBeSent() {
        XCTAssertEqual(quickMarkProblem(" \n", hasPhoto: false), "Add a photo or paste the names first.")
        XCTAssertNil(quickMarkProblem("", hasPhoto: true))
        XCTAssertNil(quickMarkProblem(String(repeating: "x", count: 6000) + "  ", hasPhoto: false))
        XCTAssertEqual(quickMarkProblem(String(repeating: "x", count: 6003), hasPhoto: true), "3 characters too long. Keep it under 6000.")
    }

    func testTheServersAnswer() throws {
        let reply = try JSONDecoder().decode(QuickMarkReply.self, from: Data("""
        {"matched": [{"person_id": 4, "written": "Smith"}],
         "check": [{"written": "J. Lee", "why": "ambiguous", "candidates": [5, 6]},
                   {"written": "Nobody", "why": "no_match", "candidates": []},
                   {"written": "Jones - AWOL", "why": "not_accounted", "candidates": [7]},
                   {"written": "Sm..", "why": "unreadable"}, {"written": "Smyth", "why": "something new", "candidates": [4]}]}
        """.utf8))
        XCTAssertEqual(reply.matched, [QuickMarkMatch(personId: 4, written: "Smith")])
        XCTAssertEqual(reply.check.map(\.reason), [
            "Could be more than one person.", "No one on this check by that name.", "Noted on the list as not accounted for.",
            "Too hard to read.", "Not sure this is the same person.",
        ])
        XCTAssertEqual(reply.check[0].candidates, [5, 6])
        XCTAssertEqual(reply.check[3].candidates, [])
        // Something that is not an answer is never "nobody on the list".
        XCTAssertThrowsError(try JSONDecoder().decode(QuickMarkReply.self, from: Data("{}".utf8)))
    }

    func testNeedsHelpIsNeverReplaced() {
        let entries = [entry(1, "SPC", "A"), entry(2, "SGT", "B", "unreached", note: "Called twice"), entry(3, "PV2", "C", "help", note: "Ride"),
                       entry(4, "PFC", "D", "accounted")]
        let s = QuickMarkSort([1, 2, 3, 4, 9, 1], entries)
        XCTAssertEqual(s.mark.map(\.personId), [1, 2])
        XCTAssertEqual(s.already.map(\.personId), [4])
        XCTAssertEqual(s.help.map(\.personId), [3])
        XCTAssertEqual(s.gone, 1)
        XCTAssertEqual(s.marks, [CheckMark(personId: 1, result: "accounted", seen: "pending"),
                                 CheckMark(personId: 2, result: "accounted", note: "Called twice", seen: "unreached")])
        XCTAssertEqual(quickMarkNames(s.mark), "SGT B, A; SPC A, A", "senior first")
    }

    func testOnlyWhatIsStillMineIsPutBack() {
        let saved = [entry(1, "SPC", "A", "accounted", by: "me", at: "10:00"), entry(2, "SGT", "B", "accounted", by: "me", at: "10:00"),
                     entry(3, "SGT", "C", "accounted", by: "me", at: "10:00"), entry(4, "SGT", "D", "accounted", by: "me", at: "10:00")]
        let now = [saved[0], entry(2, "SGT", "B", "help", by: "other", at: "10:01"),
                   entry(3, "SGT", "C", "accounted", by: "other", at: "10:02")]
        XCTAssertEqual(checkStillMine(saved, now), [1], "changed, marked again by somebody else, or gone")
    }
}
