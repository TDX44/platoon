import Foundation
import Observation
import PlatoonCore

/// The form over one soldier's profile, rank and name. It opens on a profile
/// asked for just now, and sends only what the leader changed on it.
@Observable
@MainActor
final class ProfileEditModel {
    let store: RosterStore
    let personId: Int
    private var session: SessionModel { store.session }
    /// The profile the form was filled from. Without one there is no form: a
    /// blank box would look like a field nobody had filled in.
    let loaded = Live<SoldierProfile>()

    private(set) var draft: ProfileDraft?
    private(set) var identity: IdentityDraft?
    /// What the server said about a field, until that field is changed.
    private var refused: [String: String] = [:]
    /// Fields whose error is shown: left once, or a save was tried.
    private var shown: Set<String> = []
    private(set) var saveError: String?
    private(set) var saving = false

    /// Hands the soldier's page what the server has now.
    @ObservationIgnored var onSaved: (SoldierProfile) -> Void = { _ in }

    init(store: RosterStore, personId: Int) {
        self.store = store
        self.personId = personId
    }

    var name: String { store.person(personId).map(personLabel) ?? "Soldier" }
    var isDirty: Bool { draft?.isDirty == true || identity?.isDirty == true }

    // MARK: - Loading

    func start() async {
        guard draft == nil else { return }
        await loaded.load(session) { [self] in try await fetch() }
        guard draft == nil, let profile = loaded.value, let person = store.person(personId) else { return }
        identity = IdentityDraft(person)
        draft = ProfileDraft(profile)
    }

    private func fetch(retrying: Bool = true) async throws -> SoldierProfile {
        try await session.api.get("/api/personnel/\(personId)/profile", retrying: retrying)
    }

    // MARK: - Editing

    func edit(_ key: String, _ change: (inout ProfileDraft) -> Void) {
        guard var d = draft else { return }
        change(&d)
        // A text field writes its value again when it loses the keyboard.
        guard d != draft else { return }
        draft = d
        touched(key)
    }

    func editIdentity(_ key: String, _ change: (inout IdentityDraft) -> Void) {
        guard var d = identity else { return }
        change(&d)
        guard d != identity else { return }
        identity = d
        touched(key)
    }

    private func touched(_ key: String) {
        refused[key] = nil
        saveError = nil
    }

    /// The leader has left the field: say now what is wrong with it.
    func left(_ key: String) {
        shown.insert(key)
        if PROFILE_PHONE_IDS.contains(key), problem(key) == nil { draft?[phone: key].tidy() }
    }

    private var problems: [String: String] {
        (identity?.problems ?? [:]).merging(draft?.problems ?? [:]) { a, _ in a }.merging(refused) { _, b in b }
    }

    private func problem(_ key: String) -> String? { problems[key] }

    /// What to show under a field.
    func error(_ key: String) -> String? { shown.contains(key) ? problem(key) : nil }

    /// The fields from top to bottom, to find the first one to fix.
    static let order: [String] = ["rank", "last", "first"] + PROFILE_GROUPS.flatMap { group in
        group.fields.flatMap { $0.key == "address" ? ["address"] + ADDRESS_FIELDS : [$0.key] }
    }

    // MARK: - Saving

    private static let halfSaved = "Rank and name are saved. The rest is not."

    enum Outcome: Equatable {
        case saved
        /// The form stays open. The field to go to, if there is one.
        case notSaved(String?)
        case sessionEnded
    }

    func save() async -> Outcome {
        guard !saving, let draft, let identity else { return .notSaved(nil) }
        shown.formUnion(Self.order)
        let wrong = problems
        guard wrong.isEmpty else {
            saveError = wrong.count == 1 ? "One field needs fixing." : "\(wrong.count) fields need fixing."
            Haptics.failed()
            return .notSaved(Self.order.first { wrong[$0] != nil })
        }
        guard isDirty else { return .saved }
        saving = true
        saveError = nil
        // Not tied to the sheet: closing it must not cut a write short.
        return await Task { [self] in
            defer { saving = false }
            var before = ""
            if identity.isDirty {
                switch await store.saveIdentity(identity.changes, for: personId) {
                case .saved(let row):
                    self.identity = IdentityDraft(row)
                    before = Self.halfSaved + " "
                case .failed(let message, let field): return refuse(message, field)
                case .unknown(let message): return refuse(message, nil, known: false)
                case .sessionEnded: return .sessionEnded
                }
            }
            if draft.isDirty {
                let outcome = await saveProfile(draft, before: before)
                guard outcome == .saved else { return outcome }
            }
            store.notices.confirm("\(name): changes saved.")
            Haptics.marked()
            return .saved
        }.value
    }

    private func saveProfile(_ draft: ProfileDraft, before: String) async -> Outcome {
        do {
            let saved: SoldierProfile = try await session.api.write(
                "PUT", "/api/personnel/\(personId)/profile", body: SoldierProfile(draft.changes)).value
            return adopt(saved)
        } catch {
            if error is CancellationError || error as? APIError == .outcomeUnknown {
                let now: SoldierProfile
                do {
                    now = try await fetch(retrying: false)
                } catch {
                    guard await session.absorb(error) != nil else { return .sessionEnded }
                    return refuse((before.isEmpty ? "" : "Rank and name are saved. ") + "The connection dropped while saving, and the profile can't be loaded to check. Your changes are still here: saving them again is safe.", nil, known: false)
                }
                let left = draft.rebased(on: now)
                if !left.isDirty { return adopt(now) }
                self.draft = left
                return refuse(before + "The connection dropped and your changes are not on the server. They are still here: try again.", nil)
            }
            guard let message = await session.absorb(error) else { return .sessionEnded }
            guard case .server(let status, _, let field) = error as? APIError else { return refuse(before + message, nil) }
            if status == 404 {
                Task { await store.refresh() }
                return refuse(before + "They are no longer on this roster.", nil)
            }
            return refuse(before + message, field)
        }
    }

    private func adopt(_ saved: SoldierProfile) -> Outcome {
        draft = ProfileDraft(saved)
        onSaved(saved)
        session.countsChanged()   // the directory shows the phone and the MOS
        return .saved
    }

    /// `known` is false when nobody can say whether it was saved: then neither
    /// does this.
    private func refuse(_ message: String, _ field: String?, known: Bool = true) -> Outcome {
        Haptics.failed()
        if let field, Self.order.contains(field) { refused[field] = message }
        saveError = !known || message.hasPrefix(Self.halfSaved) ? message : "Not saved. \(message)"
        return .notSaved(field)
    }
}
