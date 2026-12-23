import Foundation

// The personnel directory: `GET /api/directory` and index.html's
// renderDirectory(). Tests: DailyTests.

/// One row of `GET /api/directory`. The server sends the DOD ID and the date of
/// birth too; a list has no use for them, so they are not even decoded.
public struct DirectoryEntry: Decodable, Sendable, Hashable, Identifiable, Ranked {
    /// The soonest absence that has not started.
    public struct Next: Decodable, Sendable, Hashable {
        public var status: String
        public var fromDate: String
        public var toDate: String

        enum CodingKeys: String, CodingKey {
            case status
            case fromDate = "from_date"
            case toDate = "to_date"
        }

        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            status = c.lenient(String.self, .status) ?? ""
            fromDate = c.lenient(String.self, .fromDate) ?? ""
            toDate = c.lenient(String.self, .toDate) ?? ""
        }
    }

    public var id: Int
    public var rank: String
    public var last: String
    public var first: String
    public var unitId: Int
    public var status: String
    public var toDate: String
    public var mos: String
    public var phone: String
    public var next: Next?

    enum CodingKeys: String, CodingKey {
        case id, rank, last, first, status, mos, phone
        case unitId = "unit_id"
        case toDate = "to_date"
        case next = "next_absence"
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(Int.self, forKey: .id)
        rank = c.lenient(String.self, .rank) ?? ""
        last = c.lenient(String.self, .last) ?? ""
        first = c.lenient(String.self, .first) ?? ""
        unitId = c.lenient(Int.self, .unitId) ?? 0
        status = c.lenient(String.self, .status) ?? ""
        toDate = c.lenient(String.self, .toDate) ?? ""
        mos = c.lenient(String.self, .mos) ?? ""
        phone = c.lenient(String.self, .phone) ?? ""
        next = c.lenient(Next.self, .next)
    }
}

/// `renderDirectory()`'s filter: rank, last, first and MOS. Each word has to
/// match somewhere, as in the roster's search.
public func matchesDirectorySearch(_ p: DirectoryEntry, _ term: String) -> Bool {
    let fields = [p.rank, p.last, p.first, p.mos].map { $0.lowercased() }
    return term.lowercased().split(whereSeparator: \.isWhitespace)
        .allSatisfy { word in fields.contains { $0.contains(word) } }
}

/// `directoryValue(r, 'name')`: the directory's default order, by last name.
public func directorySort(_ a: DirectoryEntry, _ b: DirectoryEntry) -> Int {
    jsLocaleCompare("\(a.last) \(a.first)".lowercased(), "\(b.last) \(b.first)".lowercased())
}

/// `phoneHtml()`'s rule: what a stored phone may be used for.
public enum PhoneUse: Sendable, Hashable {
    case none
    /// A whole number for its country: how to show it, and what to dial.
    case dial(shown: String, e164: String)
    /// A DSN, an extension, half a number: text, never dialled.
    case text(String)
}

public func phoneUse(_ raw: String) -> PhoneUse {
    let s = raw.jsTrimmed
    if s.isEmpty { return .none }
    let e164 = phoneE164(s)
    return e164.isEmpty ? .text(s) : .dial(shown: formatPhone(s), e164: e164)
}
