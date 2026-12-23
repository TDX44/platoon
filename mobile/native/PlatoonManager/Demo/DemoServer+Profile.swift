#if DEBUG
import Foundation
import PlatoonCore

// server.py's get_profile(), update_profile(), _name_errors() and the email
// settings.
extension DemoServer {
    private func whole(_ id: Int) -> [String: Any] {
        let stored = profiles[id] ?? [:]
        return Dictionary(uniqueKeysWithValues: PROFILE_FIELDS.map { ($0, (stored[$0] ?? "") as Any) }).merging(["person_id": id]) { $1 }
    }

    func profile(_ id: Int) -> Reply {
        person(id) == nil ? .error(404, "Not found") : Reply(json: whole(id))
    }

    func updateProfile(_ id: Int, _ req: Request) -> Reply {
        guard person(id) != nil else { return .error(404, "Not found") }
        var updates = req.body.filter { PROFILE_FIELDS.contains($0.key) }
        if updates.isEmpty { return .error(400, "No fields to update") }
        if let first = validateProfile(&updates).first { return .error(400, first.message, field: first.field) }
        if let no = profileRefusal, updates[no.field] != nil { return .error(400, no.message, field: no.field) }
        profiles[id, default: [:]].merge(updates) { $1 }
        return Reply(json: whole(id))
    }

    /// Checks only the names that are in the body.
    func nameError(_ body: [String: String]) -> Reply? {
        for key in ["last", "first"] {
            guard let value = body[key]?.trimmingCharacters(in: .whitespacesAndNewlines) else { continue }
            if value.isEmpty { return .error(400, "First and last name are required.", field: key) }
            if let message = validateField(key, value) { return .error(400, message, field: key) }
        }
        return nil
    }

    func seedProfiles() {
        for (i, p) in people.enumerated() {
            // 555-0100 to 555-0199 are nobody's numbers.
            profiles[p.id] = ["phone": "(254) 555-0\(100 + i)", "email": "\(p.first.lowercased())@demo.invalid", "mos": i % 4 == 0 ? "68W" : "11B"]
        }
        for (last, fields) in DemoData.profiles {
            if let p = people.first(where: { $0.last == last }) { profiles[p.id, default: [:]].merge(fields) { $1 } }
        }
    }

    // MARK: - Email notifications

    /// `_notify_prefs_from()` and `_save_notify_prefs()`.
    func saveNotifications(_ req: Request) -> Reply {
        guard let change = req.raw.flatMap({ try? JSONDecoder().decode(NotificationChange.self, from: $0) }) else {
            return .error(400, "accountability_enabled must be true or false.")
        }
        for (key, time) in [("accountability_time", change.accountabilityTime), ("digest_time", change.digestTime)] {
            if let time, ClockTime.date(time) == nil { return .error(400, "\(key) must be a time (HH:MM, 24-hour).") }
        }
        notifications = notifications.applying(change)
        return .model(notifications)
    }
}
#endif
