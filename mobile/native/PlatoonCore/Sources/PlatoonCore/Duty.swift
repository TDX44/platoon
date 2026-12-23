import Foundation

// The duty roster: `GET /api/duty`, `GET /api/duty/conflicts` and
// `POST /api/duty/bulk`. Tests: DailyTests.

/// `#dutyType`'s options.
public let DUTY_TYPES: [String] = ["CQ", "Staff Duty", "Runner", "Driver"]

/// `DUTY_NOTES_MAX_LEN`: the server cuts longer notes off without saying so.
public let DUTY_NOTES_MAX_LEN = 200

/// Counted as the server counts, in code points.
public func dutyNotesCut(_ notes: String) -> String {
    let scalars = notes.unicodeScalars
    return scalars.count <= DUTY_NOTES_MAX_LEN ? notes : String(String.UnicodeScalarView(scalars.prefix(DUTY_NOTES_MAX_LEN)))
}

/// Why somebody is away on a day: `_conflict_from()`.
public struct DutyConflict: Codable, Sendable, Hashable {
    public var status: String
    /// "on leave 7SEP-20SEP"
    public var label: String

    public init(status: String, label: String) { self.status = status; self.label = label }
}

/// A `duty_roster` row. The name is the soldier's as it was when the duty was
/// entered, so it still reads right once they are gone (`personId` nil).
public struct DutyEntry: Codable, Sendable, Hashable, Identifiable, Ranked {
    public var id: Int
    public var date: String
    public var unitId: Int?
    public var dutyType: String
    public var personId: Int?
    public var rank: String
    public var last: String
    public var first: String
    public var notes: String
    /// Away that day after all, as of now.
    public var conflict: DutyConflict?

    enum CodingKeys: String, CodingKey {
        case id, date, rank, last, first, notes, conflict
        case unitId = "unit_id"
        case dutyType = "duty_type"
        case personId = "person_id"
    }

    public init(id: Int, date: String, unitId: Int?, dutyType: String, personId: Int?, rank: String = "",
                last: String = "", first: String = "", notes: String = "", conflict: DutyConflict? = nil) {
        self.id = id; self.date = date; self.unitId = unitId; self.dutyType = dutyType; self.personId = personId
        self.rank = rank; self.last = last; self.first = first; self.notes = notes; self.conflict = conflict
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(Int.self, forKey: .id)
        date = c.lenient(String.self, .date) ?? ""
        unitId = c.lenient(Int.self, .unitId)
        dutyType = c.lenient(String.self, .dutyType) ?? ""
        personId = c.lenient(Int.self, .personId)
        rank = c.lenient(String.self, .rank) ?? ""
        last = c.lenient(String.self, .last) ?? ""
        first = c.lenient(String.self, .first) ?? ""
        notes = c.lenient(String.self, .notes) ?? ""
        conflict = c.lenient(DutyConflict.self, .conflict)
    }

    /// `renderDutyRoster()`'s name.
    public var name: String { last.isEmpty && first.isEmpty ? "Unassigned" : fullLabel(self) }
}

/// The body of `POST /api/duty/bulk`, which skips an entry that is already
/// there (`POST /api/duty` would book it twice).
public struct DutyBulk: Codable, Sendable, Hashable {
    public struct Entry: Codable, Sendable, Hashable {
        public var date: String
        public var dutyType: String
        public var personId: Int
        public var notes: String

        enum CodingKeys: String, CodingKey {
            case date, notes
            case dutyType = "duty_type"
            case personId = "person_id"
        }

        public init(date: String, dutyType: String, personId: Int, notes: String) {
            self.date = date; self.dutyType = dutyType; self.personId = personId
            self.notes = dutyNotesCut(notes.jsTrimmed)
        }
    }

    public var unitId: Int
    public var entries: [Entry]

    enum CodingKeys: String, CodingKey {
        case entries
        case unitId = "unit_id"
    }

    public init(unitId: Int, entries: [Entry]) { self.unitId = unitId; self.entries = entries }
}

public struct DutyBulkReply: Codable, Sendable, Hashable {
    public var created: Int
    public var skipped: Int
    public var entries: [DutyEntry]

    public init(created: Int, skipped: Int, entries: [DutyEntry]) {
        self.created = created; self.skipped = skipped; self.entries = entries
    }
}
