import Foundation

// What the edit form holds before it is saved, and what of it is sent. The
// website sends the whole form; this sends only what the leader changed, so a
// phone number another leader has just corrected stays corrected.
// Tests: ProfileTests.

public struct ProfileDraft: Sendable, Hashable {
    /// One weapon of the list, with an identity of its own while it is edited.
    public struct WeaponRow: Sendable, Hashable, Identifiable {
        public let id: Int
        public var weapon: String
        public var date: String
    }

    /// The profile the form was filled from.
    public private(set) var base: SoldierProfile
    private var texts: [String: String]
    private var phones: [String: PhoneInput]
    public private(set) var weapons: [WeaponRow]
    /// The leader said the old free text can go.
    public var discardsOldAddress = false
    public var discardsOldWeapons = false
    private var nextRow = 0

    /// Fields with a box of their own; the old free-text address has none.
    private static let textFields = PROFILE_FIELDS.filter {
        !PROFILE_PHONE_IDS.contains($0) && $0 != "address" && $0 != "weapons_qual"
    }

    public init(_ profile: SoldierProfile) {
        base = profile
        texts = Dictionary(uniqueKeysWithValues: Self.textFields.map { ($0, normalizeField($0, profile[$0])) })
        phones = Dictionary(uniqueKeysWithValues: PROFILE_PHONE_IDS.map { ($0, PhoneInput(profile[$0])) })
        weapons = []
        for row in parseWeapons(profile["weapons_qual"]) ?? [] { addWeapon(row.weapon, row.date) }
    }

    public subscript(_ key: String) -> String {
        get { texts[key] ?? "" }
        set { texts[key] = newValue }
    }

    public subscript(phone key: String) -> PhoneInput {
        get { phones[key] ?? PhoneInput("") }
        set { phones[key] = newValue }
    }

    public mutating func addWeapon(_ weapon: String = "", _ date: String = "") {
        weapons.append(WeaponRow(id: nextRow, weapon: weapon, date: date))
        nextRow += 1
    }

    public mutating func removeWeapon(_ id: Int) { weapons.removeAll { $0.id == id } }

    public mutating func setWeapon(_ id: Int, weapon: String? = nil, date: String? = nil) {
        guard let i = weapons.firstIndex(where: { $0.id == id }) else { return }
        if let weapon { weapons[i].weapon = weapon }
        if let date { weapons[i].date = date }
    }

    // MARK: - What is sent

    private var filledWeapons: [WeaponQual] {
        weapons.filter { !$0.weapon.isEmpty || !$0.date.isEmpty }.map { WeaponQual(weapon: $0.weapon, date: $0.date) }
    }

    /// The new `weapons_qual`, or nil when the leader did not touch it. Rows
    /// replace the old text; without any, only discarding it does.
    private var weaponsChange: String? {
        let rows = filledWeapons
        guard let before = parseWeapons(base["weapons_qual"]) else {
            if !rows.isEmpty { return weaponsJSON(rows) }
            return discardsOldWeapons ? "" : nil
        }
        // A row the form can't show in full is only a change once it is changed.
        if weapons.map({ WeaponQual(weapon: $0.weapon, date: $0.date) }) == before { return nil }
        let new = rows.isEmpty ? "" : weaponsJSON(rows)
        return rows == before ? nil : new
    }

    /// The body of the PUT: the fields the leader changed, normalised, and no
    /// others. A stored spelling the form shows tidied up is not a change.
    public var changes: [String: String] {
        var out: [String: String] = [:]
        for f in Self.textFields {
            let new = normalizeField(f, self[f])
            if new != normalizeField(f, base[f]) { out[f] = new }
        }
        for f in PROFILE_PHONE_IDS {
            let new = self[phone: f].value
            if new != PhoneInput(base[f]).value { out[f] = new }
        }
        if let w = weaponsChange { out["weapons_qual"] = w }
        if discardsOldAddress && !base["address"].isEmpty { out["address"] = "" }
        return out
    }

    /// Something would be lost by closing the form.
    public var isDirty: Bool { !changes.isEmpty }

    /// Why each changed field can't be saved. What the leader did not touch is
    /// not sent, so an old value the rules would refuse is nobody's problem.
    public var problems: [String: String] {
        var out: [String: String] = [:]
        for (field, value) in changes {
            if let message = validateField(field, value) { out[field] = message }
        }
        if changes["weapons_qual"] != nil, weapons.contains(where: { $0.weapon.isEmpty && !$0.date.isEmpty }) {
            out["weapons_qual"] = "Pick a weapon, or remove the row."
        }
        return out
    }

    // MARK: - After a save

    /// The same edits on a newer profile: what the leader changed stays, and
    /// everything else is what the server has now.
    public func rebased(on fresh: SoldierProfile) -> ProfileDraft {
        var d = ProfileDraft(fresh)
        for key in changes.keys {
            if key == "weapons_qual" {
                d.weapons = weapons; d.nextRow = nextRow; d.discardsOldWeapons = discardsOldWeapons
            } else if key == "address" {
                d.discardsOldAddress = true
            } else if PROFILE_PHONE_IDS.contains(key) {
                d.phones[key] = phones[key]
            } else {
                d.texts[key] = texts[key]
            }
        }
        return d
    }
}

// MARK: - Rank, name, formation

/// `openEditModal()`'s fields: the ones on the roster row itself.
public struct IdentityDraft: Sendable, Hashable {
    public private(set) var base: Person
    public var rank: String
    public var last: String
    public var first: String
    public var noFormation: Bool

    public init(_ p: Person) {
        base = p
        rank = p.rank; last = p.last; first = p.first; noFormation = p.noFormation
    }

    /// The body of `PUT /api/personnel/<id>`. The keys that were not changed are
    /// left out, and the status, notes and dates are never in it.
    public struct Changes: Codable, Sendable, Hashable {
        public var rank: String?
        public var last: String?
        public var first: String?
        public var noFormation: Bool?

        enum CodingKeys: String, CodingKey {
            case rank, last, first
            case noFormation = "no_formation"
        }

        public var isEmpty: Bool { self == Changes() }

        /// Whether a roster row has all of it.
        public func isOn(_ p: Person) -> Bool {
            (rank ?? p.rank) == p.rank && (last ?? p.last) == p.last && (first ?? p.first) == p.first
                && (noFormation ?? p.noFormation) == p.noFormation
        }
    }

    public var changes: Changes {
        func changed(_ new: String, _ old: String) -> String? { new.jsTrimmed == old.jsTrimmed ? nil : new.jsTrimmed }
        return Changes(rank: changed(rank, base.rank), last: changed(last, base.last), first: changed(first, base.first),
                       noFormation: noFormation == base.noFormation ? nil : noFormation)
    }

    public var isDirty: Bool { !changes.isEmpty }

    /// `savePerson()`'s checks, on what was changed.
    public var problems: [String: String] {
        let c = changes
        var out: [String: String] = [:]
        if let rank = c.rank, !RANK_ORDER.contains(rank) { out["rank"] = "Pick a rank." }
        for (key, value) in [("last", c.last), ("first", c.first)] {
            guard let value else { continue }
            if value.isEmpty { out[key] = "Required." } else if let message = validateField(key, value) { out[key] = message }
        }
        return out
    }

    /// The same edits on the row as it is now.
    public func rebased(on p: Person) -> IdentityDraft {
        let c = changes
        var d = IdentityDraft(p)
        if c.rank != nil { d.rank = rank }
        if c.last != nil { d.last = last }
        if c.first != nil { d.first = first }
        if c.noFormation != nil { d.noFormation = noFormation }
        return d
    }
}
