import Foundation

// Quick add: `POST /api/absences/quick` reads a sentence into proposals and
// writes nothing. quick_add.py is the rule. Tests: DailyTests, AbsenceFormTests.

/// `quick_add.MAX_TEXT`.
public let QUICK_ADD_MAX_TEXT = 1000

public struct QuickAddRequest: Codable, Sendable, Hashable {
    public var text: String
    public var unitId: Int

    enum CodingKeys: String, CodingKey {
        case text
        case unitId = "unit_id"
    }

    public init(text: String, unitId: Int) { self.text = text; self.unitId = unitId }
}

/// Why it can't be sent, or nil. Code points, as the server counts.
public func quickAddProblem(_ text: String) -> String? {
    if text.jsTrimmed.isEmpty { return "Type what is happening first." }
    let over = text.jsTrimmed.unicodeScalars.count - QUICK_ADD_MAX_TEXT
    return over > 0 ? "\(over) characters too long. Keep it under \(QUICK_ADD_MAX_TEXT)." : nil
}

/// One absence as the AI read it. Not booked.
public struct QuickProposal: Codable, Sendable, Hashable {
    /// Nil when no soldier clearly matches.
    public var personId: Int?
    /// The name as the leader wrote it.
    public var name: String
    public var status: String
    /// "" when unclear.
    public var fromDate: String
    public var toDate: String
    public var school: String
    public var location: String
    public var reason: String
    /// What the leader should check before saving; "" for nothing.
    public var question: String

    enum CodingKeys: String, CodingKey {
        case name, status, school, location, reason, question
        case personId = "person_id"
        case fromDate = "from_date"
        case toDate = "to_date"
    }

    public init(personId: Int?, name: String, status: String, fromDate: String = "", toDate: String = "",
                school: String = "", location: String = "", reason: String = "", question: String = "") {
        self.personId = personId; self.name = name; self.status = status; self.fromDate = fromDate
        self.toDate = toDate; self.school = school; self.location = location; self.reason = reason; self.question = question
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        personId = c.lenient(Int.self, .personId)
        name = c.lenient(String.self, .name) ?? ""
        let word = c.lenient(String.self, .status) ?? ""
        // A status this app has no button for is left for the leader to pick.
        status = ABSENCE_STATUSES.contains(word) ? word : ""
        let from = c.lenient(String.self, .fromDate) ?? "", to = c.lenient(String.self, .toDate) ?? ""
        fromDate = isRealDate(from) ? from : ""
        toDate = isRealDate(to) ? to : ""
        school = c.lenient(String.self, .school) ?? ""
        location = c.lenient(String.self, .location) ?? ""
        reason = c.lenient(String.self, .reason) ?? ""
        question = c.lenient(String.self, .question) ?? ""
    }
}

public struct QuickAddReply: Codable, Sendable, Hashable {
    public var proposals: [QuickProposal]
    public init(proposals: [QuickProposal]) { self.proposals = proposals }
}
