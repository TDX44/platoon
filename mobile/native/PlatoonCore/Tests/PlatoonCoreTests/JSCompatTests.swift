import XCTest
@testable import PlatoonCore

final class JSCompatTests: XCTestCase {
    /// `names.sort((a, b) => a.localeCompare(b))` printed by node 24 (ICU), the
    /// order rankSort() and unitChildren() depend on.
    static let nodeOrder: [String] = [
        "", "10th Platoon", "1st Platoon", "2026-03-02", "2026-03-17", "2nd Platoon", "9999-12-31",
        "a", "A", "a b", "a_b", "a-b", "a,b", "a.b", "ab", "aB", "Ab", "AB", "Aesir", "Æsir",
        "alvarez", "Alvarez", "Álvarez", "Avila", "Ávila", "b", "B", "Celik", "Çelik",
        "D'Angelo", "Dangelo", "De La Cruz", "del Rio", "Del Rio", "DeLaCruz", "Ea", "éa", "eb",
        "hector", "Hector", "Héctor", "hq", "HQ", "Mc Donald", "Mcdonald", "McDonald",
        "Mueller", "Muller", "Müller", "Nunez", "Nuñez", "Núñez", "o'brien", "O'Brien", "Obrien",
        "OBrien", "Ost", "Øst", "smith", "Smith", "SMITH", "Smíth", "Smith Jones", "Smith-Jones",
        "Smith.Jones", "St John", "St-John", "St,John", "St. John", "Strasse", "Straße",
        "Z10", "Z2", "zZ", "Zz",
    ]

    func testLocaleCompareMatchesNode() {
        // Sort a scrambled copy; the result must be node's order exactly.
        let scrambled = Array(Self.nodeOrder.reversed())
        XCTAssertEqual(scrambled.jsSorted(jsLocaleCompare), Self.nodeOrder)
        let rotated = Array(Self.nodeOrder[37...] + Self.nodeOrder[..<37])
        XCTAssertEqual(rotated.jsSorted(jsLocaleCompare), Self.nodeOrder)
    }

    func testLocaleComparePairs() {
        XCTAssertEqual(jsLocaleCompare("x", "X"), -1)
        XCTAssertEqual(jsLocaleCompare("X", "x"), 1)
        XCTAssertEqual(jsLocaleCompare("same", "same"), 0)
        XCTAssertEqual(jsLocaleCompare("\u{e4}", "a\u{308}"), 0, "canonically equivalent")
        XCTAssertEqual(jsLocaleCompare("1st Platoon", "2nd Platoon"), -1)
    }

    func testStableSort() {
        let input = [(1, "b"), (2, "a"), (3, "b"), (4, "a")]
        XCTAssertEqual(input.jsSorted { jsLocaleCompare($0.1, $1.1) }.map(\.0), [2, 4, 1, 3])
    }

    func testPadEnd() {
        XCTAssertEqual("SPC".jsPadEnd(5), "SPC  ")
        XCTAssertEqual("".jsPadEnd(5), "     ")
        XCTAssertEqual("TOOLONG".jsPadEnd(5), "TOOLONG")
    }
}
