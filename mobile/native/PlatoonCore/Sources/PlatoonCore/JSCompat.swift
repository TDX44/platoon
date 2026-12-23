import Foundation

// The few JavaScript behaviours the web client's rules depend on, so the
// ported rules give the same answers without guessing at Foundation's.

// MARK: - String.prototype.localeCompare

/// `a.localeCompare(b)` as node/V8 (ICU root collation) answers it, for the
/// text a roster actually holds: names, unit names, YYYY-MM-DD dates.
///
/// Foundation's locale-aware compare differs between Apple and Linux and
/// `localizedStandardCompare` sorts digits numerically ("Z2" < "Z10"), which
/// ICU's default does not, so this is an explicit three-level comparison:
///   1. primary: base letters, case- and accent-blind, with ICU's ordering of
///      ASCII punctuation (whitespace < _ < - < , < ... < $) < digits < letters;
///      ß/æ/œ expand to ss/ae/oe, ø and đ/ł compare as o/d/l;
///   2. secondary: unaccented before accented, left to right;
///   3. tertiary: lowercase before uppercase, left to right.
/// Pinned against node's output in JSCompatTests.
public func jsLocaleCompare(_ a: String, _ b: String) -> Int {
    if a == b { return 0 }
    let ka = CollationKey(a), kb = CollationKey(b)
    for level in 0..<3 {
        let x: [Int], y: [Int]
        switch level {
        case 0: (x, y) = (ka.primary, kb.primary)
        case 1: (x, y) = (ka.secondary, kb.secondary)
        default: (x, y) = (ka.tertiary, kb.tertiary)
        }
        let c = compareSeq(x, y)
        if c != 0 { return c }
    }
    return 0
}

private func compareSeq(_ x: [Int], _ y: [Int]) -> Int {
    for (p, q) in zip(x, y) where p != q { return p < q ? -1 : 1 }
    if x.count == y.count { return 0 }
    return x.count < y.count ? -1 : 1
}

/// ICU root order of printable ASCII, as node sorts it (letters handled apart).
private let icuPunctuation: [Character: Int] = {
    let order = " _-,;:!?.'\"()[]{}@*/\\&#%`^+<=>|~$"
    var m: [Character: Int] = [:]
    for (i, ch) in order.enumerated() { m[ch] = 10 + i }
    return m
}()

private let expansions: [Character: String] = [
    "ß": "ss", "æ": "ae", "Æ": "AE", "œ": "oe", "Œ": "OE",
]
private let baseFolds: [Character: Character] = [
    "ø": "o", "Ø": "O", "đ": "d", "Đ": "D", "ł": "l", "Ł": "L", "ı": "i",
]

private struct CollationKey {
    var primary: [Int] = []
    var secondary: [Int] = []
    var tertiary: [Int] = []

    init(_ s: String) {
        for ch in s {
            if let exp = expansions[ch] {
                for e in exp { add(e, accent: 1) }
                continue
            }
            if let base = baseFolds[ch] {
                add(base, accent: 1)
                continue
            }
            // Canonical decomposition: base scalar first, then combining marks.
            let scalars = Array(String(ch).decomposedStringWithCanonicalMapping.unicodeScalars)
            guard let first = scalars.first else { continue }
            let marks = scalars.dropFirst().reduce(0) { $0 * 31 + Int($1.value) }
            add(Character(first), accent: marks)
        }
    }

    private mutating func add(_ ch: Character, accent: Int) {
        let scalar = ch.unicodeScalars.first!
        let v = Int(scalar.value)
        let primaryWeight: Int
        var caseWeight = 0
        if ch.isWhitespace {
            primaryWeight = 10                                // ICU: all whitespace sorts as one
        } else if let w = icuPunctuation[ch] {
            primaryWeight = w
        } else if v >= 0x30 && v <= 0x39 {
            primaryWeight = 1000 + (v - 0x30)
        } else if ch.isLetter {
            let lower = String(ch).lowercased()
            caseWeight = (String(ch) == lower) ? 0 : 1
            let lv = Int(lower.unicodeScalars.first!.value)
            primaryWeight = 2000 + lv
        } else {
            primaryWeight = 500 + v                           // other symbols: before digits
        }
        primary.append(primaryWeight)
        secondary.append(accent)
        tertiary.append(caseWeight)
    }
}

// MARK: - Array.prototype.sort

extension Array {
    /// A stable sort with a JS-style comparator (negative, zero, positive),
    /// as `Array.prototype.sort` is required to be since ES2019. Swift's own
    /// `sort` makes no stability promise.
    public func jsSorted(_ cmp: (Element, Element) -> Int) -> [Element] {
        enumerated().sorted { l, r in
            let c = cmp(l.element, r.element)
            return c != 0 ? c < 0 : l.offset < r.offset
        }.map(\.element)
    }
}

// MARK: - Small helpers

extension String {
    /// `String.prototype.trim()`.
    var jsTrimmed: String { trimmingCharacters(in: .whitespacesAndNewlines) }

    /// `String.prototype.padEnd(n)`, counted in UTF-16 units like JS.
    func jsPadEnd(_ n: Int) -> String {
        let len = utf16.count
        return len >= n ? self : self + String(repeating: " ", count: n - len)
    }
}

/// True when `pattern` matches the whole of `s` (JS `^...$` without the `m`
/// flag: no allowance for a trailing newline, unlike ICU's or Python's `$`).
func fullMatch(_ pattern: String, _ s: String) -> Bool {
    guard let re = try? NSRegularExpression(pattern: "^(?:" + pattern + ")\\z") else { return false }
    let range = NSRange(s.startIndex..<s.endIndex, in: s)
    return re.firstMatch(in: s, options: [], range: range) != nil
}

/// ASCII digit test, like JS `\d` (Python's `\d` also takes other scripts' digits).
@inline(__always) func isASCIIDigit(_ c: Character) -> Bool {
    guard let a = c.asciiValue else { return false }
    return a >= 0x30 && a <= 0x39
}
