#if DEBUG
import Foundation
import Observation
import PlatoonCore

/// server.py's part of the API the app uses, in memory: the same status codes,
/// the same refusals and the same absence lifecycle (`_sync_person_status()`,
/// `_end_running_absence()`, `_absence_window()`). Where this and server.py
/// disagree, this is wrong.
@Observable
@MainActor
final class DemoServer: Transport {
    enum Fault: String, CaseIterable {
        /// The phone has no connection: nothing leaves it.
        case offline
        /// The app's own error, as JSON: rolled back, nothing saved.
        case error500 = "500"
        /// The tunnel's error page: nobody knows whether the app got it.
        case badGateway = "502"
        /// The server does the work and the answer never arrives.
        case lost
        case conflict = "409"
        case locked = "402"
        case rateLimited = "429"
        case busy = "503"
        case inactive
    }

    /// `patchy`: every third write. `reports`: only saving a report. `quick`: only
    /// what is read by an AI (quick add, quick mark). `marks`: only marks on a check.
    enum FaultScope: String, CaseIterable { case writes, reads, all, patchy, reports, quick, marks }

    struct Request: Equatable {
        let method: String
        let path: String
        let body: [String: String]
        var query: [String: String] = [:]
        /// The body as it was sent, for the ones with lists in them.
        var raw: Data?
        var isWrite: Bool { method != "GET" }
        /// "PUT /api/personnel/7"
        var line: String { "\(method) \(path)" }
    }

    var fault: Fault?
    var faultOn: FaultScope = .writes
    @ObservationIgnored var delay: Double = 0
    /// Everything that arrived, for the tests.
    @ObservationIgnored private(set) var log: [Request] = []
    /// Runs before a request is handled / after, before its answer is sent. A
    /// test holds one here to choose who wins a race.
    @ObservationIgnored var onArrival: ((Request) async -> Void)?
    @ObservationIgnored var beforeReply: ((Request) async -> Void)?
    /// An answer of the test's own, in place of the route's.
    @ObservationIgnored var scripted: ((Request) -> Reply?)?

    @ObservationIgnored var people: [Person]
    @ObservationIgnored var events: [Absence] = []
    /// `report_history`, oldest first.
    @ObservationIgnored var reports: [SavedReport] = []
    @ObservationIgnored let units: [OrgUnit]
    /// `personnel_profile`, and what the app may ask of it: DemoServer+Profile.
    @ObservationIgnored var profiles: [Int: [String: String]] = [:]
    /// A field rule the server has and the app does not know, for the tests.
    @ObservationIgnored var profileRefusal: (field: String, message: String)?
    /// `duty_roster`: DemoServer+Unit.
    @ObservationIgnored var duties: [DutyEntry] = []
    @ObservationIgnored var notifications = NotificationPrefs(accountabilityEnabled: true, accountabilityTime: "09:00",
                                                              email: "demo.leader@demo.invalid")
    /// `accountability_checks` and their entries: DemoServer+Checks.
    @ObservationIgnored var checks: [DemoCheck] = []
    /// False: the server from before each unit could have its own check open.
    @ObservationIgnored var checksPerUnit = true
    /// `QUICK_ADD_ROOTS`: DemoServer+QuickAdd.
    @ObservationIgnored var offersQuickAdd = true
    @ObservationIgnored var quickCooldown = 3.0
    @ObservationIgnored var lastQuickAdd: Date?
    @ObservationIgnored private var writes = 0
    @ObservationIgnored private var nextId = 9000
    @ObservationIgnored let clock: @Sendable () -> Date
    @ObservationIgnored var accountId = 1
    static let timezone = "America/Chicago"

    var today: String { DutyDay.today(in: Self.timezone, now: clock()) }

    init(_ roster: DemoData.Roster, clock: @escaping @Sendable () -> Date = { Date() }) {
        self.clock = clock
        units = DemoData.units(roster)
        defer { if roster == .company { seedReports(); seedChecks() } }
        people = DemoData.people(roster)
        for i in people.indices {
            if DemoData.marked.contains(people[i].last) { people[i].presentDate = today }
            people[i].noFormation = DemoData.skipsFormation.contains(people[i].last)
        }
        for (last, status, from, to, notes, location, series) in DemoData.absences {
            guard let p = people.first(where: { $0.last == last }) else { continue }
            book(p.id, status, from: day(from), to: to.map(day) ?? "", notes: notes, location: location, series: series)
        }
        seedProfiles()
        seedDuties()
    }

    /// A duty day `offset` days from today.
    func day(_ offset: Int) -> String {
        let duty = DutyDay(timeZoneIdentifier: Self.timezone)
        let now = duty.date(from: today)!
        return duty.string(for: duty.calendar.date(byAdding: .day, value: offset, to: now)!)
    }

    /// Another leader books something behind the app's back.
    @discardableResult
    func book(_ personId: Int, _ status: String, from: String, to: String, notes: String = "",
              location: String = "", series: String? = nil) -> Absence {
        nextId += 1
        let row = Absence(id: nextId, personId: personId, status: status, fromDate: from, toDate: to, notes: notes,
                          createdAt: today + " 06:00:00", state: "scheduled", seriesId: series, location: location)
        events.append(row)
        syncStatus(personId)
        return event(row.id)!
    }

    func person(_ id: Int) -> Person? { people.first { $0.id == id } }
    func person(named last: String) -> Person { people.first { $0.last == last }! }
    func event(_ id: Int) -> Absence? { events.first { $0.id == id } }

    // MARK: - Transport

    func reply(to request: URLRequest) async throws -> (Data, URLResponse) {
        let object = request.httpBody.flatMap { try? JSONSerialization.jsonObject(with: $0) } as? [String: Any] ?? [:]
        let query = URLComponents(url: request.url!, resolvingAgainstBaseURL: false)?.queryItems ?? []
        let req = Request(method: request.httpMethod ?? "GET", path: request.url?.path ?? "", body: object.mapValues(Self.text),
                          query: Dictionary(query.map { ($0.name, $0.value ?? "") }) { $1 }, raw: request.httpBody)
        log.append(req)
        await onArrival?(req)
        if delay > 0 { try await Task.sleep(for: .seconds(delay)) }
        let unit = req.query["unit"].flatMap(Int.init)
        let answer: Reply
        switch activeFault(req) {
        case nil where scripted?(req) != nil: answer = scripted!(req)!
        case .conflict where req.path.hasSuffix("/marks"):
            // What a mark collides with is another leader's.
            let marks = req.raw.flatMap { try? JSONDecoder().decode(CheckMarks.self, from: $0) }?.marks ?? []
            if let first = marks.first { markElsewhere(first.personId, "help", note: "Needs a ride") }
            answer = handle(req, unit: unit)
        case nil: answer = handle(req, unit: unit)
        case .offline: throw URLError(.notConnectedToInternet)
        case .lost:
            _ = handle(req, unit: unit)
            throw URLError(.networkConnectionLost)
        case .error500: answer = .error(500, "Something went wrong on the server.")
        case .badGateway: answer = Reply(status: 502, data: Data("<html>Bad gateway</html>".utf8), type: "text/html")
        case .conflict: answer = .error(409, "That absence is already booked.")
        case .locked: answer = Reply(status: 402, json: ["error": "subscription_required", "billing": ["state": "LOCKED"]])
        case .rateLimited: answer = Reply(status: 429, json: ["error": "Slow down."], headers: ["Retry-After": "30"])
        case .busy where req.path.hasSuffix("/read-list"):
            answer = .error(503, "Could not reach Claude. Try again, or mark them by hand.")
        case .busy: answer = .error(503, "Sign-in is unavailable right now. Try again in a moment.")
        case .inactive:
            answer = Reply(status: 403, json: ["error": "Your account has been deactivated. Ask an organization owner to reactivate it.",
                                               "code": "account_inactive", "is_active": false])
        }
        await beforeReply?(req)
        var headers = answer.headers
        headers["Content-Type"] = answer.type
        return (answer.data, HTTPURLResponse(url: request.url!, statusCode: answer.status, httpVersion: nil, headerFields: headers)!)
    }

    /// A JSON value as text. `as? Bool` alone would take the number 1 for true.
    private static func text(_ value: Any) -> String {
        if let s = value as? String { return s }
        if let n = value as? NSNumber, CFGetTypeID(n) == CFBooleanGetTypeID() { return n.boolValue ? "true" : "false" }
        return "\(value)"
    }

    private func activeFault(_ req: Request) -> Fault? {
        // Signing in works whatever is switched on, or there is no demo to see.
        // A locked account signs in too; it is GET /api/units that says so.
        if req.path == "/api/auth/sync" || req.path == "/api/me" { return nil }
        switch faultOn {
        case .writes: return req.isWrite ? fault : nil
        case .reads: return req.isWrite ? nil : fault
        case .all: return fault
        case .patchy:
            if req.isWrite { writes += 1 }
            return req.isWrite && writes % 3 == 0 ? fault : nil
        case .reports: return req.isWrite && req.path == "/api/reports" ? fault : nil
        case .quick: return req.path == "/api/absences/quick" || req.path.hasSuffix("/read-list") ? fault : nil
        case .marks: return req.path.hasSuffix("/marks") ? fault : nil
        }
    }

    struct Reply {
        var status: Int
        var data: Data
        var type = "application/json"
        var headers: [String: String] = [:]

        init(status: Int, data: Data, type: String) { self.status = status; self.data = data; self.type = type }
        init(status: Int = 200, json: Any, headers: [String: String] = [:]) {
            self.status = status
            data = (try? JSONSerialization.data(withJSONObject: json)) ?? Data()
            self.headers = headers
        }
        static func model<T: Encodable>(_ value: T, status: Int = 200) -> Reply {
            Reply(status: status, data: (try? JSONEncoder().encode(value)) ?? Data(), type: "application/json")
        }
        static func error(_ status: Int, _ message: String, field: String? = nil) -> Reply {
            Reply(status: status, json: ["error": message].merging(field.map { ["field": $0] } ?? [:]) { $1 })
        }
    }

    // MARK: - Routes

    private func handle(_ req: Request, unit: Int?) -> Reply {
        let parts = req.path.split(separator: "/").map(String.init)
        let id = parts.count > 2 ? Int(parts[2]) : nil
        switch (req.method, parts.dropFirst().first, id, parts.count > 3 ? parts[3] : nil) {
        case ("GET", "me", nil, _) where parts.last == "notifications": return .model(notifications)
        case ("PUT", "me", nil, _) where parts.last == "notifications": return saveNotifications(req)
        case ("GET", "directory", _, _): return directory(unit)
        case ("GET", "availability", _, _): return availability(unit, req.query)
        case ("GET", "duty", nil, _):
            return parts.last == "conflicts" ? dutyConflicts(unit, req.query["date"] ?? "") : duty(unit, req.query["date"] ?? "")
        case ("POST", "duty", nil, _) where parts.last == "bulk": return addDuties(req)
        case ("DELETE", "duty", let id?, nil): return deleteDuty(id)
        case ("GET", "personnel", let id?, "profile"): return profile(id)
        case ("PUT", "personnel", let id?, "profile"): return updateProfile(id, req)
        case ("POST", "absences", nil, _) where parts.last == "quick": return quickAdd(req)
        case ("GET", "checks", nil, _): return listChecks(unit)
        case ("POST", "checks", nil, _): return startCheck(req)
        case ("GET", "checks", let id?, nil): return getCheck(id)
        case ("POST", "checks", let id?, "marks"): return markCheck(id, req)
        case ("POST", "checks", let id?, "read-list"): return readList(id, req)
        case ("POST", "checks", let id?, "close"): return closeCheck(id)
        case ("DELETE", "checks", let id?, nil): return deleteCheck(id)
        case ("POST", "auth", _, _), ("GET", "me", _, _):
            return .model(Me(id: accountId, username: "demo", email: notifications.email, fullName: "Demo Leader", unitId: 1, unitName: units[0].name,
                             unitSlug: units[0].slug, role: "owner", rootId: 1, timezone: Self.timezone, quickAdd: offersQuickAdd))
        case ("GET", "units", _, _): return listUnits()
        case ("GET", "personnel", nil, _): return roster(unit)
        case ("PUT", "personnel", let id?, nil): return updatePerson(id, req.body)
        case ("GET", "personnel", let id?, "absences"):
            guard person(id) != nil else { return .error(404, "Not found") }
            reconcile()
            return .model(AbsencesResponse(absences: events.filter { $0.personId == id }
                .sorted { ($0.fromDate, $0.id) > ($1.fromDate, $1.id) }))
        case ("POST", "personnel", let id?, "schedule"): return schedule(id, req.body)
        case ("PUT", "schedules", let id?, nil): return editSchedule(id, req.body)
        case ("DELETE", "schedules", let id?, nil):
            guard let row = event(id) else { return .error(404, "Not found") }
            events.removeAll { $0.id == id }
            syncStatus(row.personId)
            return Reply(json: ["success": true])
        case ("GET", "settings", _, _):
            return .model(UnitSettings(tdySchools: DemoData.schools, tdyLocations: DemoData.locations, timezone: Self.timezone))
        case ("GET", "reports", nil, _): return listReports(unit)
        case ("POST", "reports", nil, _): return addReport(req.body)
        case ("GET", "reports", let id?, nil):
            return reports.first { $0.id == id }.map { .model($0) } ?? .error(404, "Not found")
        default: return .error(404, "Not found")
        }
    }

    private func listUnits() -> Reply {
        reconcile()
        let day = today
        return .model(units.map { unit in
            var u = unit
            let own = people.filter { $0.unitId == u.id }
            u.count = own.count
            u.present = own.filter { isPresentToday($0, today: day) }.count
            u.unaccounted = own.filter { isUnaccounted($0, today: day) }.count
            return u
        })
    }

    private func roster(_ unit: Int?) -> Reply {
        guard let unit, units.contains(where: { $0.id == unit }) else { return .error(403, "Forbidden") }
        reconcile()
        let ids = Set(UnitTree(units).unitSubtree(unit))
        return .model(people.filter { ids.contains($0.unitId) }.map { p in
            var row = p
            row.scheduledEvents = events.filter { $0.personId == p.id && $0.state != "completed" }
                .sorted { ($0.fromDate, $0.toDate, $0.id) < ($1.fromDate, $1.toDate, $1.id) }
            return row
        })
    }

    /// `update_person()`.
    private func updatePerson(_ id: Int, _ body: [String: String]) -> Reply {
        if let refused = nameError(body) { return refused }
        let guarded = body["only_if_unaccounted"] == "true"
        if guarded, body["status"] != "present" || body["present_date"] != today {
            return .error(400, "A guarded present mark must be for today.")
        }
        guard let i = people.firstIndex(where: { $0.id == id }) else { return .error(404, "Not found") }
        let cached = people[i].status
        syncStatus(id)
        let before = people[i]
        var body = body
        if body["status"] == "present", cached == "present", before.status != "present", !guarded {
            // It began just now, and the sender had not seen it: not a decision
            // to end it.
            body["status"] = before.status
            body["present_date"] = nil
        }
        if guarded {
            let reason = before.status != "present" ? "away" : before.presentDate == today ? "already_accounted" : nil
            if let reason { return row(id, extra: ["skipped": true, "skip_reason": reason]) }
        }
        if body["status"] == "present", before.status != "present", let seen = body["seen_status"],
           [seen, body["seen_from_date"] ?? "", body["seen_to_date"] ?? ""] != [before.status, before.fromDate, before.toDate] {
            return .error(409, "\(personLabel(before)) is now on the roster as \(statusLabel(before.status)). Nothing was changed. Check their status, then try again.")
        }
        let status = body["status"] ?? before.status
        guard status == "present" || status == before.status else {
            return .error(400, "Book an absence with POST /api/personnel/<id>/schedule; this route only marks a soldier present.")
        }
        if let day = body["present_date"] { people[i].presentDate = day }
        if let rank = body["rank"] { people[i].rank = rank }
        if let last = body["last"] { people[i].last = last }
        if let first = body["first"] { people[i].first = first }
        if let skips = body["no_formation"] { people[i].noFormation = skips == "true" }
        if status == "present" {
            if before.status != "present" { people[i].clearAbsence() }
            if let notes = body["notes"] { people[i].notes = notes }
            if before.status != "present" { endRunning(id) }
        }
        return row(id)
    }

    /// `SELECT * FROM personnel`: no scheduled_events on this one.
    private func row(_ id: Int, extra: [String: Any] = [:]) -> Reply {
        guard let p = person(id), let data = try? JSONEncoder().encode(p),
              var json = try? JSONSerialization.jsonObject(with: data) as? [String: Any] else { return .error(404, "Not found") }
        json["scheduled_events"] = nil
        return Reply(json: json.merging(extra) { $1 })
    }

    /// `add_scheduled_event()`.
    private func schedule(_ id: Int, _ body: [String: String]) -> Reply {
        guard person(id) != nil else { return .error(404, "Not found") }
        let status = body["status"] ?? ""
        guard ABSENCE_STATUSES.contains(status) else { return .error(400, "Invalid scheduled status") }
        let w = window(body, status)
        if let error = w.error { return .error(400, error) }
        if let dup = live(id, status, w.from, w.to) { return .model(dup) }
        return .model(book(id, status, from: w.from, to: w.to, notes: body["notes"] ?? "", location: body["location"] ?? ""), status: 201)
    }

    /// `update_scheduled_event()`.
    private func editSchedule(_ id: Int, _ body: [String: String]) -> Reply {
        guard let i = events.firstIndex(where: { $0.id == id }) else { return .error(404, "Not found") }
        if events[i].state == "completed" { return .error(400, "That absence is already over and can no longer be edited.") }
        let status = body["status"] ?? ""
        guard ABSENCE_STATUSES.contains(status) else { return .error(400, "Invalid scheduled status") }
        let w = window(body, status)
        if let error = w.error { return .error(400, error) }
        if let clash = live(events[i].personId, status, w.from, w.to), clash.id != id {
            return .error(409, "That absence is already booked.")
        }
        events[i].status = status; events[i].fromDate = w.from; events[i].toDate = w.to
        events[i].notes = body["notes"] ?? ""; events[i].location = body["location"] ?? ""
        syncStatus(events[i].personId)
        return .model(events[i])
    }

    private func live(_ id: Int, _ status: String, _ from: String, _ to: String) -> Absence? {
        events.first { $0.personId == id && $0.status == status && $0.fromDate == from && $0.toDate == to && $0.state != "completed" }
    }

    /// `_absence_window()`.
    private func window(_ body: [String: String], _ status: String) -> (from: String, to: String, error: String?) {
        for key in ["from_date", "to_date"] {
            let v = body[key] ?? ""
            if !v.isEmpty && !isRealDate(v) { return ("", "", "\(key) must be a date (YYYY-MM-DD).") }
        }
        let from = body["from_date"].flatMap { $0.isEmpty ? nil : $0 } ?? today
        var to = body["to_date"] ?? ""
        if to.isEmpty && SAME_DAY_STATUSES.contains(status) { to = from }
        if !to.isEmpty && to < from { return ("", "", "The absence ends before it starts.") }
        return (from, to, nil)
    }

    // MARK: - The absence lifecycle

    func reconcile() { for p in people { syncStatus(p.id) } }

    private func state(_ e: Absence) -> String {
        if !e.toDate.isEmpty && e.toDate < today { return "completed" }
        return !e.fromDate.isEmpty && e.fromDate > today ? "scheduled" : "active"
    }

    /// `_sync_person_status()`.
    private func syncStatus(_ id: Int) {
        guard let i = people.firstIndex(where: { $0.id == id }) else { return }
        let live = events.indices.filter { events[$0].personId == id && events[$0].state != "completed" }
            .sorted { (events[$0].fromDate, events[$0].id) < (events[$1].fromDate, events[$1].id) }
        let winner = live.last { state(events[$0]) == "active" }
        var winnerIsNew = false
        for e in live {
            let natural = state(events[e])
            let want = natural == "active" && e != winner ? "completed" : natural
            if want == "active" && events[e].state != "active" { winnerIsNew = true }
            events[e].state = want
        }
        let cached = ABSENCE_STATUSES.contains(people[i].status)
        if let winner, winnerIsNew || cached {
            let w = events[winner]
            people[i].status = w.status; people[i].fromDate = w.fromDate
            people[i].toDate = w.toDate; people[i].notes = w.notes
        } else if winner == nil, cached {
            people[i].clearAbsence()
        }
    }

    /// `_end_running_absence()`: closed yesterday, or today if it began today.
    private func endRunning(_ id: Int) {
        for e in events.indices where events[e].personId == id && events[e].state == "active" {
            events[e].toDate = events[e].fromDate == today ? today : day(-1)
            events[e].state = "completed"
        }
    }
}

private extension Person {
    mutating func clearAbsence() { status = "present"; fromDate = ""; toDate = ""; notes = "" }
}
#endif
