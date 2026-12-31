import Foundation

// Quick mark: `POST /api/checks/<id>/read-list` reads a photo or a pasted list
// into the people it names on a full accountability check, and writes nothing.
// quick_mark.py is the rule and the guard against a wrong match; what a match
// then means is index.html's `quickMarkSort()`. Tests: QuickMarkTests.

/// `quick_mark.MAX_TEXT`.
public let QUICK_MARK_MAX_TEXT = 6000
/// The largest photo the server takes, before base64.
public let QUICK_MARK_MAX_BYTES = 3 * 1024 * 1024
/// `QUICK_MARK_PX` and the size tried after it: the longer side.
public let QUICK_MARK_SIDES = [2000, 1500]

public struct QuickMarkRequest: Codable, Sendable, Hashable {
    public var text: String
    /// A base64 JPEG, or "" without a photo.
    public var image: String

    public init(text: String, image: Data?) {
        self.text = text.jsTrimmed
        self.image = image?.base64EncodedString() ?? ""
    }
}

/// Why it can't be sent, or nil. Code points, as the server counts.
public func quickMarkProblem(_ text: String, hasPhoto: Bool) -> String? {
    let length = text.jsTrimmed.unicodeScalars.count
    if length == 0 && !hasPhoto { return "Add a photo or paste the names first." }
    let over = length - QUICK_MARK_MAX_TEXT
    return over > 0 ? "\(over) character\(over == 1 ? "" : "s") too long. Keep it under \(QUICK_MARK_MAX_TEXT)." : nil
}

/// Somebody on the check whose name is clearly on the list.
public struct QuickMarkMatch: Codable, Sendable, Hashable {
    public var personId: Int
    public var written: String

    enum CodingKeys: String, CodingKey {
        case written
        case personId = "person_id"
    }

    public init(personId: Int, written: String = "") { self.personId = personId; self.written = written }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        personId = try c.decode(Int.self, forKey: .personId)
        written = c.lenient(String.self, .written) ?? ""
    }
}

/// Something on the list that marked nobody: what was written, why, and who it
/// may be.
public struct QuickMarkLine: Codable, Sendable, Hashable {
    public var written: String
    public var why: String
    public var candidates: [Int]

    public init(written: String, why: String, candidates: [Int] = []) {
        self.written = written; self.why = why; self.candidates = candidates
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        written = c.lenient(String.self, .written) ?? ""
        why = c.lenient(String.self, .why) ?? ""
        candidates = c.lenient([Int].self, .candidates) ?? []
    }

    /// `QUICK_MARK_WHY`; a reason this app does not know is a doubt.
    public var reason: String {
        switch why {
        case "no_match": return "No one on this check by that name."
        case "ambiguous": return "Could be more than one person."
        case "not_accounted": return "Noted on the list as not accounted for."
        case "unreadable": return "Too hard to read."
        default: return "Not sure this is the same person."
        }
    }
}

public struct QuickMarkReply: Codable, Sendable, Hashable {
    public var matched: [QuickMarkMatch]
    public var check: [QuickMarkLine]

    public init(matched: [QuickMarkMatch], check: [QuickMarkLine] = []) { self.matched = matched; self.check = check }

    /// `matched` must be there: without it this is some other answer, not a list
    /// with nobody on it.
    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        matched = try c.decode([QuickMarkMatch].self, forKey: .matched)
        check = c.lenient([QuickMarkLine].self, .check) ?? []
    }
}

/// `quickMarkSort()`: what a match means now, not when the list was sent. A
/// leader may have marked some of them while it was being read.
public struct QuickMarkSort: Sendable, Hashable {
    /// Pending or not reached: these are marked.
    public var mark: [CheckEntry] = []
    public var already: [CheckEntry] = []
    /// Needs help is never replaced by a name on a list.
    public var help: [CheckEntry] = []
    /// No longer on the check.
    public var gone = 0

    public init(_ matched: [Int], _ entries: [CheckEntry]) {
        let byId = Dictionary(entries.map { ($0.personId, $0) }) { first, _ in first }
        var seen: Set<Int> = []
        for id in matched where seen.insert(id).inserted {
            guard let e = byId[id] else { gone += 1; continue }
            switch e.result {
            case "accounted": already.append(e)
            case "help": help.append(e)
            default: mark.append(e)
            }
        }
    }

    /// What to send for `mark`. A note stays with its soldier.
    public var marks: [CheckMark] {
        mark.map { CheckMark(personId: $0.personId, result: "accounted", note: $0.note, seen: $0.result) }
    }
}

/// `quickMarkNames()`: "SGT Smith, John; SPC Lee, Amy", senior first.
public func quickMarkNames(_ entries: [CheckEntry]) -> String {
    entries.jsSorted(rankSort).map { $0.rank.isEmpty ? lastFirst($0) : "\($0.rank) \(lastFirst($0))" }.joined(separator: "; ")
}

/// Which of `saved` (the entries as this leader's marks left them) are still
/// exactly that, by person: only those may be put back.
public func checkStillMine(_ saved: [CheckEntry], _ entries: [CheckEntry]) -> Set<Int> {
    let now = Dictionary(entries.map { ($0.personId, $0) }) { first, _ in first }
    return Set(saved.filter { mine in
        guard let e = now[mine.personId] else { return false }
        return e.result == mine.result && e.markedAt == mine.markedAt && e.markedBy == mine.markedBy
    }.map(\.personId))
}
