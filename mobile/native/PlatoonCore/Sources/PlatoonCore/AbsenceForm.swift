import Foundation

// The status form's rules, ported from index.html (setAwayStatus(),
// absenceFormProblem(), openAbsenceModal(), saveTdyLeave()) and checked against
// server.py's _absence_window(). Tests: AbsenceFormTests.

/// The statuses the form offers, in the order the leader reaches for them.
public let ABSENCE_STATUSES: [String] = ["leave", "pass", "tdy", "late", "excused", "other", "ftr"]

/// `SAME_DAY_STATUSES`: today to today by nature.
public let SAME_DAY_STATUSES: [String] = ["late", "excused"]

/// `absenceFormProblem(status, from, to)`: what stops the form from saving, or
/// "" when nothing does. A leave or a pass with no end is a clerical error.
public func absenceFormProblem(_ status: String, _ from: String, _ to: String) -> String {
    if status.isEmpty { return "Pick a status first." }
    if (status == "leave" || status == "pass") && to.isEmpty {
        return "\(status == "leave" ? "Leave" : "A pass") needs an end date."
    }
    return ""
}

/// Whether a window covers a day: `_derive_state()`'s bounds, where a blank end
/// is open-ended.
public func absenceCovers(from: String, to: String, day: String) -> Bool {
    from <= day && (to.isEmpty || to >= day)
}

/// The body of `POST /api/personnel/<id>/schedule` and `PUT /api/schedules/<id>`.
public struct AbsencePayload: Codable, Sendable, Hashable {
    public var status: String
    public var fromDate: String
    public var toDate: String
    public var notes: String
    public var location: String

    enum CodingKeys: String, CodingKey {
        case status, notes, location
        case fromDate = "from_date"
        case toDate = "to_date"
    }
}

/// The status form's contents, before they are an absence.
public struct AbsenceDraft: Sendable, Hashable {
    /// "" until the leader picks one: nothing is preselected for a new booking.
    public var status: String
    /// YYYY-MM-DD; `to` may be "" (no end date).
    public private(set) var from: String
    public private(set) var to: String
    /// The free text of a `REASON_FIELDS` status.
    public var reason: String
    public var school: String
    public var location: String
    /// The row being edited, or nil for a new booking.
    public let existing: Absence?
    /// What quick add read, or nil. Its dates are the leader's own words.
    private let proposal: QuickProposal?
    /// Quick add could not tell when it starts: the leader has to say, because
    /// a blank start is booked as today.
    public private(set) var needsStart = false

    /// A blank form for a new absence starting today.
    public init(today: String) {
        status = ""; from = today; to = ""; reason = ""; school = ""; location = ""; existing = nil; proposal = nil
    }

    /// `fillQuickProposal()`: the form filled from what quick add read.
    public init(proposal p: QuickProposal, today: String) {
        existing = nil
        proposal = p
        status = p.status
        needsStart = p.fromDate.isEmpty
        from = needsStart ? today : p.fromDate
        to = p.toDate
        school = p.status == "tdy" ? p.school : ""
        location = p.status == "tdy" ? p.location : ""
        reason = REASON_FIELDS[p.status] == nil ? "" : p.reason
    }

    /// `openAbsenceModal(eventId)`: the form filled from the row being edited.
    /// "School - Location" is packed in the notes; an older row can hold the
    /// location in its own column instead.
    public init(editing row: Absence, today: String) {
        existing = row
        proposal = nil
        status = row.status
        from = row.fromDate.isEmpty ? today : row.fromDate
        to = row.toDate
        reason = ""; school = ""; location = ""
        if row.status == "tdy" {
            if !row.location.isEmpty {
                school = row.notes; location = row.location
            } else if let dash = row.notes.range(of: " - ") {
                school = String(row.notes[..<dash.lowerBound]); location = String(row.notes[dash.upperBound...])
            } else {
                school = row.notes
            }
        } else if REASON_FIELDS[row.status] != nil {
            reason = row.notes
        }
    }

    /// Moves the start; an end left before it is cleared (`onAwayDateChange()`).
    public mutating func setFrom(_ day: String) {
        from = day
        needsStart = false
        if !to.isEmpty && to < from { to = "" }
    }

    public mutating func setTo(_ day: String) { to = day }

    /// Late and excused are today only, so the form shows no dates for them.
    /// The exception is a row already booked as one on other days (a repeating
    /// weekly appointment): editing its reason must not move it to today. Nor
    /// may "a dental appointment on Friday" from quick add become today's.
    public func datesFixedToToday(_ today: String) -> Bool {
        guard SAME_DAY_STATUSES.contains(status) else { return false }
        if let proposal, proposal.status == status {
            return proposal.fromDate == today && (proposal.toDate.isEmpty || proposal.toDate == today)
        }
        guard let row = existing, row.status == status else { return true }
        return row.fromDate == today && row.toDate == today
    }

    /// The window that would be sent.
    public func window(today: String) -> (from: String, to: String) {
        if datesFixedToToday(today) { return (today, today) }
        let start = from.isEmpty ? today : from
        return (start, to.isEmpty && SAME_DAY_STATUSES.contains(status) ? start : to)
    }

    /// Why it cannot be saved, or nil.
    public func problem(today: String) -> String? {
        let w = window(today: today)
        if needsStart && !status.isEmpty && !datesFixedToToday(today) { return "Pick a start date." }
        let message = absenceFormProblem(status, w.from, w.to)
        if !message.isEmpty { return message }
        if !w.to.isEmpty && w.to < w.from { return "The absence ends before it starts." }
        return nil
    }

    /// The notes the edited row already had that this status has no field for,
    /// or whose field was left blank after changing the status. They are kept,
    /// and the form says so.
    public var keptNotes: String {
        guard let row = existing, !row.notes.isEmpty else { return "" }
        let hasField = status == "tdy" || REASON_FIELDS[status] != nil
        if !hasField { return row.notes }
        return status != row.status && typedNotes.isEmpty ? row.notes : ""
    }

    /// True for a row whose location sits in its own column: it stays there.
    private var usesLocationColumn: Bool { status == "tdy" && !(existing?.location ?? "").isEmpty }

    private var typedNotes: String {
        if status == "tdy" {
            let parts = usesLocationColumn ? [school] : [school, location]
            return parts.map(\.jsTrimmed).filter { !$0.isEmpty }.joined(separator: " - ")
        }
        return REASON_FIELDS[status] != nil ? reason.jsTrimmed : ""
    }

    public func payload(today: String) -> AbsencePayload {
        let w = window(today: today)
        let kept = keptNotes
        return AbsencePayload(status: status, fromDate: w.from, toDate: w.to,
                              notes: kept.isEmpty ? typedNotes : kept,
                              location: usesLocationColumn ? location.jsTrimmed : (existing?.location ?? ""))
    }

    /// The running absence this would end, or nil. Only one absence can be
    /// current: `_sync_person_status()` files the older one as history the
    /// moment another covers today, and history is never brought back.
    public func wouldEnd(_ running: Absence?, today: String) -> Absence? {
        guard let running = rival(running, today: today), !losesTo(running, today: today) else { return nil }
        return running
    }

    /// Why this can't be saved while `running` is current, or nil. The server
    /// keeps the current absence that starts last (then the newest row), so one
    /// that starts before it would be filed as history the moment it is saved.
    public func blocked(by running: Absence?, today: String) -> String? {
        guard let running = rival(running, today: today), losesTo(running, today: today) else { return nil }
        return "This starts before their current absence (\(absenceTitle(running))), so it would go straight to their history. "
            + "Edit or end that one first, or choose a later start."
    }

    /// `running`, when it and this one would both cover today.
    private func rival(_ running: Absence?, today: String) -> Absence? {
        guard let running, running.id != existing?.id else { return nil }
        let w = window(today: today)
        guard absenceCovers(from: w.from, to: w.to, day: today) else { return nil }
        // The same booking again: the server hands back the row it has.
        if existing == nil, running.status == status, running.fromDate == w.from, running.toDate == w.to { return nil }
        return running
    }

    /// `_sync_person_status()`'s order: from_date, then id. A new booking gets
    /// the highest id.
    private func losesTo(_ running: Absence, today: String) -> Bool {
        (window(today: today).from, existing?.id ?? .max) < (running.fromDate, running.id)
    }
}

/// "Leave, 1MAR – 14MAR", for a question that has to name an absence.
public func absenceTitle(_ a: Absence) -> String {
    [statusLabel(a.status), absenceRange(from: a.fromDate, to: a.toDate)].filter { !$0.isEmpty }.joined(separator: ", ")
}
