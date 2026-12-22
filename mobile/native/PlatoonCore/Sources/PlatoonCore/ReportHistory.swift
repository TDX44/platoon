import Foundation

// The saved reports: the rows of /api/reports, and `reportTextKey()` /
// `reportSavedToday()` from index.html, which keep one text from being saved
// twice. Tests: ReportHistoryTests.

/// A `report_history` row. GET /api/reports lists them without `text`.
public struct SavedReport: Codable, Sendable, Hashable, Identifiable {
    public var id: Int
    public var unitId: Int?
    public var unitName: String
    public var text: String
    /// "YYYY-MM-DD HH:MM:SS" on the organization's clock. Shown as it is.
    public var createdAt: String
    /// The username of whoever saved it.
    public var createdBy: String

    enum CodingKeys: String, CodingKey {
        case id, text
        case unitId = "unit_id"
        case unitName = "unit_name"
        case createdAt = "created_at"
        case createdBy = "created_by"
    }

    public init(id: Int, unitId: Int? = nil, unitName: String = "", text: String = "", createdAt: String = "",
                createdBy: String = "") {
        self.id = id; self.unitId = unitId; self.unitName = unitName; self.text = text
        self.createdAt = createdAt; self.createdBy = createdBy
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(Int.self, forKey: .id)
        unitId = c.lenient(Int.self, .unitId)
        unitName = c.lenient(String.self, .unitName) ?? ""
        text = c.lenient(String.self, .text) ?? ""
        createdAt = c.lenient(String.self, .createdAt) ?? ""
        createdBy = c.lenient(String.self, .createdBy) ?? ""
    }
}

/// The body of `POST /api/reports`.
public struct ReportPayload: Codable, Sendable, Hashable {
    public var unitId: Int
    public var unitName: String
    public var text: String

    enum CodingKeys: String, CodingKey {
        case text
        case unitId = "unit_id"
        case unitName = "unit_name"
    }

    public init(unitId: Int, unitName: String, text: String) {
        self.unitId = unitId; self.unitName = unitName; self.text = text
    }
}

/// "22 Dec 2026, 06:41" from a stored `created_at`. It is text, not an instant:
/// it already is the organization's time, and the phone's zone has no say.
public func reportStamp(_ createdAt: String) -> String {
    let s = createdAt.replacingOccurrences(of: "T", with: " ")
    let day = reportDateLabel(day: String(s.prefix(10)))
    let time = s.dropFirst(11).prefix(5)
    return day.isEmpty ? String(s.prefix(16)) : day + (time.isEmpty ? "" : ", \(time)")
}

/// `reportTextKey(unitId, text)`: djb2 (xor) over the UTF-16 units, in base 36.
public func reportTextKey(unitId: Int, text: String) -> String {
    var h: UInt32 = 5381
    for unit in text.utf16 { h = (h &* 33) ^ UInt32(unit) }
    return "\(unitId):\(text.utf16.count):\(String(h, radix: 36))"
}

/// Which texts one account has saved on one duty day. Kept on the phone, so a
/// relaunch does not save the same report again.
public struct ReportSavedLog: Codable, Sendable, Hashable {
    public enum Entry: Sendable, Hashable { case saved, unsure }

    public private(set) var day: String
    private var saved: Set<String> = []
    /// Sent, and no answer yet or ever: perhaps saved. Never sent again except
    /// by the leader.
    private var unsure: Set<String> = []

    public init(day: String = "") { self.day = day }

    /// `reportSavedToday(day)`: yesterday's keys say nothing about today.
    public func on(_ day: String) -> ReportSavedLog { self.day == day ? self : ReportSavedLog(day: day) }

    public func entry(_ key: String) -> Entry? {
        saved.contains(key) ? .saved : unsure.contains(key) ? .unsure : nil
    }

    /// nil: certainly not saved, so the next show, copy or share tries again.
    public mutating func set(_ key: String, _ entry: Entry?) {
        saved.remove(key); unsure.remove(key)
        switch entry {
        case .saved: saved.insert(key)
        case .unsure: unsure.insert(key)
        case nil: break
        }
    }
}
