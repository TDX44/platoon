import Foundation

// Who is free: `GET /api/availability` and index.html's availability page.
// Tests: DailyTests.

/// `MAX_AVAILABILITY_DAYS`.
public let MAX_AVAILABILITY_DAYS = 366

/// The day or range asked about. It cannot hold one the server refuses.
public struct AvailabilityQuestion: Sendable, Hashable {
    public private(set) var from: String
    /// The last day, or "" for the one day.
    public private(set) var to: String

    public init(from: String, to: String = "") {
        self.from = from
        self.to = ""
        setTo(to)
    }

    /// Moves the start; an end left before it, or too far after it, is dropped
    /// (`onAvailabilityDates()`).
    public mutating func setFrom(_ day: String) { self = AvailabilityQuestion(from: day, to: to) }

    public mutating func setTo(_ day: String) {
        to = day > from && day <= lastDay ? day : ""
    }

    /// The latest end the server takes.
    public var lastDay: String { addDays(from, MAX_AVAILABILITY_DAYS - 1) }
    public var span: Int { to.isEmpty ? 1 : daysBetween(from, to) + 1 }

    /// `AVAIL_QUICK`.
    public static func quick(today: String) -> [(label: String, question: AvailabilityQuestion)] {
        [("Today", .init(from: today)), ("Tomorrow", .init(from: addDays(today, 1))),
         ("Next 7 days", .init(from: today, to: addDays(today, 6)))]
    }
}

public struct Availability: Decodable, Sendable, Hashable {
    public struct Free: Decodable, Sendable, Hashable, Identifiable, Ranked {
        public var id: Int
        public var rank: String
        public var last: String
        public var first: String

        enum CodingKeys: String, CodingKey { case id, rank, last, first }

        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            id = try c.decode(Int.self, forKey: .id)
            rank = c.lenient(String.self, .rank) ?? ""
            last = c.lenient(String.self, .last) ?? ""
            first = c.lenient(String.self, .first) ?? ""
        }
    }

    /// Somebody who is out on at least one of the days, and why.
    public struct Out: Decodable, Sendable, Hashable, Identifiable, Ranked {
        public var id: Int
        public var rank: String
        public var last: String
        public var first: String
        public var status: String
        public var fromDate: String
        public var toDate: String
        public var notes: String
        public var location: String
        /// The days of the question they are out, in order.
        public var days: [String]
        public var wholeRange: Bool

        enum CodingKeys: String, CodingKey {
            case id, rank, last, first, status, notes, location, days
            case fromDate = "from_date"
            case toDate = "to_date"
            case wholeRange = "whole_range"
        }

        public init(from decoder: Decoder) throws {
            let c = try decoder.container(keyedBy: CodingKeys.self)
            id = try c.decode(Int.self, forKey: .id)
            rank = c.lenient(String.self, .rank) ?? ""
            last = c.lenient(String.self, .last) ?? ""
            first = c.lenient(String.self, .first) ?? ""
            status = c.lenient(String.self, .status) ?? ""
            fromDate = c.lenient(String.self, .fromDate) ?? ""
            toDate = c.lenient(String.self, .toDate) ?? ""
            notes = c.lenient(String.self, .notes) ?? ""
            location = c.lenient(String.self, .location) ?? ""
            days = c.lenient([String].self, .days) ?? []
            // Without the answer, the careful reading is that they are out.
            wholeRange = c.lenient(Bool.self, .wholeRange) ?? true
        }

        /// A day they are out that the absence shown does not explain: the
        /// server names only the newest one.
        public var hasAnotherAbsence: Bool {
            days.contains { !absenceCovers(from: fromDate, to: toDate, day: $0) }
        }
    }

    public var date: String
    public var to: String
    public var span: Int
    public var available: [Free]
    public var unavailable: [Out]

    enum CodingKeys: String, CodingKey { case date, to, span, available, unavailable }

    /// Strict about the two lists: an answer without them is not "nobody".
    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        date = try c.decode(String.self, forKey: .date)
        to = try c.decode(String.self, forKey: .to)
        span = try c.decode(Int.self, forKey: .span)
        available = try c.decode([Free].self, forKey: .available).jsSorted(rankSort)
        unavailable = try c.decode([Out].self, forKey: .unavailable).jsSorted(rankSort)
    }

    /// Out on some of the days only. They are not free for the range.
    public var partly: [Out] { unavailable.filter { !$0.wholeRange } }
    public var away: [Out] { unavailable.filter(\.wholeRange) }
}

/// Days as the leader would say them: "24DEC – 26DEC, 29DEC".
public func dayRanges(_ days: [String]) -> String {
    var runs: [(from: String, to: String)] = []
    for day in days.sorted() {
        if let last = runs.last, addDays(last.to, 1) == day { runs[runs.count - 1].to = day } else { runs.append((day, day)) }
    }
    return runs.map { absenceRange(from: $0.from, to: $0.to) }.joined(separator: ", ")
}
