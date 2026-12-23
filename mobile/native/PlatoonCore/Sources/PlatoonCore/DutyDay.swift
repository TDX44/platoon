import Foundation

/// The duty day: today's date as YYYY-MM-DD on the organization's clock
/// (`Me.timezone`), never the phone's. The web client's `getTodayStr()`.
///
/// A phone in Germany is hours into tomorrow while the roster back home is
/// still on today; every "today" the app compares against (`present_date`,
/// formation, reports) must come from here.
public struct DutyDay: Sendable {
    /// `FALLBACK_TZ` in server.py / `APP_TZ`'s default in index.html: used
    /// before /api/me has answered, and for a zone the device does not know.
    public static let fallbackTimeZone = "America/Chicago"

    public let timeZone: TimeZone
    private let clock: @Sendable () -> Date

    /// - Parameters:
    ///   - timeZoneIdentifier: an IANA zone, normally `Me.timezone`.
    ///   - clock: injectable for tests; defaults to the system clock.
    public init(timeZoneIdentifier: String, clock: @escaping @Sendable () -> Date = { Date() }) {
        self.timeZone = TimeZone(identifier: timeZoneIdentifier)
            ?? TimeZone(identifier: DutyDay.fallbackTimeZone)
            ?? TimeZone(secondsFromGMT: -6 * 3600)!
        self.clock = clock
    }

    /// Today's duty day, YYYY-MM-DD.
    public func today() -> String { string(for: clock()) }

    /// The organization's calendar: what a date picker has to run on, or a
    /// phone in another zone picks the day before.
    public var calendar: Calendar {
        var cal = Calendar(identifier: .gregorian)
        cal.timeZone = timeZone
        return cal
    }

    /// The duty day an instant falls on.
    public func string(for date: Date) -> String {
        let c = calendar.dateComponents([.year, .month, .day], from: date)
        return String(format: "%04d-%02d-%02d", c.year ?? 0, c.month ?? 0, c.day ?? 0)
    }

    /// Noon on a YYYY-MM-DD duty day (noon, so no DST change can move the
    /// day), or nil when it is not a real date.
    public func date(from day: String) -> Date? {
        guard isRealDate(day) else { return nil }
        let p = day.split(separator: "-").compactMap { Int($0) }
        return calendar.date(from: DateComponents(year: p[0], month: p[1], day: p[2], hour: 12))
    }

    /// "Tuesday 22 Dec": `homeDayLabel()`, for a heading.
    public func label(for day: String) -> String {
        guard let date = date(from: day) else { return "" }
        let f = DateFormatter()
        f.locale = Locale(identifier: "en_US_POSIX")
        f.calendar = calendar
        f.timeZone = timeZone
        f.dateFormat = "EEEE d MMM"
        return f.string(from: date)
    }

    /// Convenience: today in `timeZoneIdentifier` at `now`.
    public static func today(in timeZoneIdentifier: String, now: Date = Date()) -> String {
        DutyDay(timeZoneIdentifier: timeZoneIdentifier).string(for: now)
    }
}

/// `addDaysStr(day, n)`: a YYYY-MM-DD moved by whole days; "" for no date.
public func addDays(_ day: String, _ n: Int) -> String {
    guard let date = plainDays.date(from: day),
          let moved = plainDays.calendar.date(byAdding: .day, value: n, to: date) else { return "" }
    return plainDays.string(for: moved)
}

/// Whole days from one YYYY-MM-DD to another; 0 when either is no date.
public func daysBetween(_ from: String, _ to: String) -> Int {
    guard let a = plainDays.date(from: from), let b = plainDays.date(from: to) else { return 0 }
    return plainDays.calendar.dateComponents([.day], from: a, to: b).day ?? 0
}

/// Dates without a place: a zone whose days are all 24 hours long.
private let plainDays = DutyDay(timeZoneIdentifier: "GMT")
