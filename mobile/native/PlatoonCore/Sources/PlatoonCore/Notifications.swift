import Foundation

// The two emails an account can ask for: `GET`/`PUT /api/me/notifications`.
// Tests: DailyTests.

public struct NotificationPrefs: Codable, Sendable, Hashable {
    public var accountabilityEnabled: Bool
    /// "HH:MM", 24-hour, on the organization's clock.
    public var accountabilityTime: String
    public var digestEnabled: Bool
    public var digestTime: String
    /// False when the server has no mail set up: nothing is sent to anybody.
    public var emailEnabled: Bool
    public var email: String

    enum CodingKeys: String, CodingKey {
        case email
        case accountabilityEnabled = "accountability_enabled"
        case accountabilityTime = "accountability_time"
        case digestEnabled = "digest_enabled"
        case digestTime = "digest_time"
        case emailEnabled = "email_enabled"
    }

    public init(accountabilityEnabled: Bool = false, accountabilityTime: String = "09:00", digestEnabled: Bool = false,
                digestTime: String = "06:00", emailEnabled: Bool = true, email: String = "") {
        self.accountabilityEnabled = accountabilityEnabled; self.accountabilityTime = accountabilityTime
        self.digestEnabled = digestEnabled; self.digestTime = digestTime
        self.emailEnabled = emailEnabled; self.email = email
    }

    public func applying(_ change: NotificationChange) -> NotificationPrefs {
        var p = self
        if let v = change.accountabilityEnabled { p.accountabilityEnabled = v }
        if let v = change.accountabilityTime { p.accountabilityTime = v }
        if let v = change.digestEnabled { p.digestEnabled = v }
        if let v = change.digestTime { p.digestTime = v }
        return p
    }
}

/// The body of the PUT: only what was changed.
public struct NotificationChange: Codable, Sendable, Hashable {
    public var accountabilityEnabled: Bool?
    public var accountabilityTime: String?
    public var digestEnabled: Bool?
    public var digestTime: String?

    enum CodingKeys: String, CodingKey {
        case accountabilityEnabled = "accountability_enabled"
        case accountabilityTime = "accountability_time"
        case digestEnabled = "digest_enabled"
        case digestTime = "digest_time"
    }

    public init(accountabilityEnabled: Bool? = nil, accountabilityTime: String? = nil,
                digestEnabled: Bool? = nil, digestTime: String? = nil) {
        self.accountabilityEnabled = accountabilityEnabled; self.accountabilityTime = accountabilityTime
        self.digestEnabled = digestEnabled; self.digestTime = digestTime
    }

    public var isEmpty: Bool { self == NotificationChange() }

    /// This one, and where both change the same thing, the later one.
    public func then(_ later: NotificationChange) -> NotificationChange {
        NotificationChange(accountabilityEnabled: later.accountabilityEnabled ?? accountabilityEnabled,
                           accountabilityTime: later.accountabilityTime ?? accountabilityTime,
                           digestEnabled: later.digestEnabled ?? digestEnabled,
                           digestTime: later.digestTime ?? digestTime)
    }
}

/// "HH:MM" and a time picker's instant. The picker runs on `clockCalendar`, a
/// day with no DST gap in it, so every minute can be picked in every zone.
public enum ClockTime {
    public static let clockCalendar: Calendar = {
        var c = Calendar(identifier: .gregorian)
        c.timeZone = TimeZone(secondsFromGMT: 0)!
        return c
    }()

    public static func date(_ hhmm: String) -> Date? {
        guard fullMatch("([01][0-9]|2[0-3]):[0-5][0-9]", hhmm) else { return nil }
        let p = hhmm.split(separator: ":").compactMap { Int($0) }
        return clockCalendar.date(from: DateComponents(year: 2001, month: 1, day: 1, hour: p[0], minute: p[1]))
    }

    public static func string(_ date: Date) -> String {
        let c = clockCalendar.dateComponents([.hour, .minute], from: date)
        return String(format: "%02d:%02d", c.hour ?? 0, c.minute ?? 0)
    }
}
