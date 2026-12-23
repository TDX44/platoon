import Foundation

// A soldier's profile, ported from index.html's soldier page: the fields and
// their groups, addressText(), weaponsText(), and the form's rules
// (loadWeapons(), weaponsValue(), loadAddress(), setPhoneField(),
// onPhoneInput(), saveProfile()). Tests: ProfileTests.

/// `PROFILE_FIELD_IDS`.
public let PROFILE_FIELDS: [String] = [
    "phone", "email", "address", "emergency_name", "emergency_phone",
    "address_street", "address_street2", "address_city", "address_state", "address_zip",
    "spouse_dependents", "next_of_kin", "dod_id", "date_of_rank", "mos",
    "clearance", "ets_date", "section", "profile_notes",
    "flags", "medical_date", "dental_date", "weapons_qual", "dob",
]

public struct ProfileField: Sendable, Hashable, Identifiable {
    public let key: String
    public let label: String
    public var id: String { key }
}

public struct ProfileGroup: Sendable, Hashable, Identifiable {
    public let title: String
    public let fields: [ProfileField]
    public var id: String { title }

    init(_ title: String, _ fields: [(String, String)]) {
        self.title = title
        self.fields = fields.map { ProfileField(key: $0.0, label: $0.1) }
    }
}

/// `PERSON_DETAIL_GROUPS`. "address" stands for the five address fields.
public let PROFILE_GROUPS: [ProfileGroup] = [
    .init("Contact", [("phone", "Phone"), ("email", "Email"), ("address", "Home address")]),
    .init("Emergency & family", [("emergency_name", "Emergency contact"), ("emergency_phone", "Emergency phone"),
                                 ("spouse_dependents", "Spouse / dependents"), ("next_of_kin", "Next of kin")]),
    .init("Administrative", [("dod_id", "DOD ID"), ("dob", "Date of birth"), ("date_of_rank", "Date of rank"),
                             ("mos", "MOS"), ("clearance", "Clearance"), ("ets_date", "ETS date"), ("section", "Section / team")]),
    .init("Readiness", [("flags", "Flags"), ("medical_date", "Medical"), ("dental_date", "Dental"),
                        ("weapons_qual", "Weapons qual")]),
    .init("Notes", [("profile_notes", "Notes")]),
]

/// `GET /api/personnel/<id>/profile`: every field as the server stores it.
public struct SoldierProfile: Codable, Sendable, Hashable {
    public private(set) var values: [String: String]

    public subscript(_ key: String) -> String { values[key] ?? "" }

    public init(_ values: [String: String] = [:]) { self.values = values }

    private struct Key: CodingKey {
        let stringValue: String
        var intValue: Int? { nil }
        init(_ s: String) { stringValue = s }
        init?(stringValue: String) { self.stringValue = stringValue }
        init?(intValue: Int) { nil }
    }

    /// Strict where the other models are lenient. A field that is missing or
    /// not text would look empty here, and somebody would fill it in again.
    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: Key.self)
        _ = try c.decode(Int.self, forKey: Key("person_id"))
        values = [:]
        for f in PROFILE_FIELDS {
            guard c.contains(Key(f)) else {
                throw DecodingError.keyNotFound(Key(f), .init(codingPath: c.codingPath, debugDescription: "a profile field is missing"))
            }
            values[f] = try c.decodeIfPresent(String.self, forKey: Key(f)) ?? ""
        }
    }

    public func encode(to encoder: Encoder) throws {
        var c = encoder.container(keyedBy: Key.self)
        for (k, v) in values { try c.encode(v, forKey: Key(k)) }
    }

    /// `addressText(p)`: as an envelope reads, or the old free text.
    public var addressText: String {
        func line(_ keys: [String], _ gap: String) -> String {
            keys.map { self[$0].jsTrimmed }.filter { !$0.isEmpty }.joined(separator: gap)
        }
        let street = line(["address_street", "address_street2"], ", ")
        let tail = [self["address_city"].jsTrimmed, line(["address_state", "address_zip"], " ")].filter { !$0.isEmpty }.joined(separator: ", ")
        let text = [street, tail].filter { !$0.isEmpty }.joined(separator: "\n")
        return text.isEmpty ? self["address"].jsTrimmed : text
    }

    /// The old free-text address, while nothing has replaced it (`loadAddress()`).
    public var oldAddress: String {
        ADDRESS_FIELDS.contains { !self[$0].jsTrimmed.isEmpty } ? "" : self["address"].jsTrimmed
    }

    /// The old one-line weapons text, "" when it is a list (`loadWeapons()`).
    public var oldWeapons: String { parseWeapons(self["weapons_qual"]) == nil ? self["weapons_qual"].jsTrimmed : "" }

    /// `detailRow()`'s text for one field of `PROFILE_GROUPS`; "" is "not recorded".
    public func text(_ key: String) -> String {
        if key == "address" { return addressText }
        if key == "weapons_qual" { return weaponsText(self[key]) }
        if PROFILE_DATE_IDS.contains(key) { return formatDateWithYear(self[key].jsTrimmed) }
        return self[key].jsTrimmed
    }
}

/// `weaponsText(raw)`: "M4 — 14MAR2026, M9".
public func weaponsText(_ raw: String) -> String {
    guard let rows = parseWeapons(raw) else { return raw }
    return rows.filter { !$0.weapon.isEmpty }
        .map { $0.date.isEmpty ? $0.weapon : "\($0.weapon) — \(formatDateWithYear($0.date))" }
        .joined(separator: ", ")
}

/// `weaponsValue()`'s stored spelling, `JSON.stringify(rows)`.
public func weaponsJSON(_ rows: [WeaponQual]) -> String {
    let encoder = JSONEncoder()
    encoder.outputFormatting = .withoutEscapingSlashes
    func quoted(_ s: String) -> String {
        (try? encoder.encode(s)).flatMap { String(data: $0, encoding: .utf8) } ?? "\"\""
    }
    return "[" + rows.map { "{\"weapon\":\(quoted($0.weapon)),\"date\":\(quoted($0.date))}" }.joined(separator: ",") + "]"
}

/// A phone as the form holds it: a country beside the number.
public struct PhoneInput: Sendable, Hashable {
    public private(set) var dial: String
    public private(set) var national: String

    /// `setPhoneField()`. A number whose country is not on the list keeps its
    /// "+" in the box, where the field's error says so.
    public init(_ stored: String) {
        let split = phoneSplit(formatPhone(stored))
        dial = split.dial.isEmpty ? "1" : split.dial
        national = split.national
    }

    /// `onPhoneInput()`: a pasted "+44 20 7946 0958" brings its own country.
    /// Read under the country already picked it would be somebody else's number.
    public mutating func type(_ text: String) {
        national = text
        guard text.jsTrimmed.hasPrefix("+") else { return }
        let split = phoneSplit(text)
        if !split.dial.isEmpty { dial = split.dial; national = split.national }
    }

    public mutating func choose(dial: String) { self.dial = dial }

    /// `getPhoneField()`, in the one spelling that is stored.
    public var value: String {
        normalizeField("phone", national.jsTrimmed.hasPrefix("+") ? national : phoneJoin(dial, national))
    }

    /// Once typing is done: "3125550142" reads "(312) 555-0142".
    public mutating func tidy() { self = PhoneInput(value) }
}
