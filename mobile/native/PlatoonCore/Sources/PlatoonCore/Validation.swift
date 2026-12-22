import Foundation

// Profile field rules: `validateField()` / `normalizeField()` and their
// vocabularies, from index.html, which tests/test_validation.py proves equal
// to validation.py (the server's boundary). This is a third copy; the same
// table of cases runs against it in ValidationTests. Change all three.

/// One entry of `PHONE_COUNTRIES`.
public struct PhoneCountry: Sendable, Hashable {
    public let name: String
    /// ISO 3166-1 alpha-2, for the flag.
    public let iso: String
    public let dial: String
    public init(_ name: String, _ iso: String, _ dial: String) {
        self.name = name; self.iso = iso; self.dial = dial
    }
}

/// `PHONE_COUNTRIES`: curated, extended only by hand.
public let PHONE_COUNTRIES: [PhoneCountry] = [
    .init("United States", "US", "1"), .init("Canada", "CA", "1"), .init("Mexico", "MX", "52"),
    .init("United Kingdom", "GB", "44"), .init("Germany", "DE", "49"), .init("Italy", "IT", "39"),
    .init("Spain", "ES", "34"), .init("France", "FR", "33"), .init("Poland", "PL", "48"),
    .init("Netherlands", "NL", "31"), .init("Belgium", "BE", "32"), .init("Portugal", "PT", "351"),
    .init("Greece", "GR", "30"), .init("Turkey", "TR", "90"), .init("Romania", "RO", "40"),
    .init("Bulgaria", "BG", "359"), .init("Hungary", "HU", "36"), .init("Czechia", "CZ", "420"),
    .init("Slovakia", "SK", "421"), .init("Austria", "AT", "43"), .init("Switzerland", "CH", "41"),
    .init("Sweden", "SE", "46"), .init("Norway", "NO", "47"), .init("Denmark", "DK", "45"),
    .init("Finland", "FI", "358"), .init("Iceland", "IS", "354"), .init("Ireland", "IE", "353"),
    .init("Lithuania", "LT", "370"), .init("Latvia", "LV", "371"), .init("Estonia", "EE", "372"),
    .init("Ukraine", "UA", "380"), .init("Croatia", "HR", "385"), .init("Slovenia", "SI", "386"),
    .init("Serbia", "RS", "381"), .init("Albania", "AL", "355"), .init("North Macedonia", "MK", "389"),
    .init("Montenegro", "ME", "382"), .init("Bosnia and Herzegovina", "BA", "387"),
    .init("Luxembourg", "LU", "352"), .init("Malta", "MT", "356"), .init("Cyprus", "CY", "357"),
    .init("Moldova", "MD", "373"), .init("Georgia", "GE", "995"), .init("Armenia", "AM", "374"),
    .init("Azerbaijan", "AZ", "994"),
    .init("South Korea", "KR", "82"), .init("Japan", "JP", "81"), .init("China", "CN", "86"),
    .init("Taiwan", "TW", "886"), .init("Philippines", "PH", "63"), .init("Thailand", "TH", "66"),
    .init("Vietnam", "VN", "84"), .init("Singapore", "SG", "65"), .init("Malaysia", "MY", "60"),
    .init("Indonesia", "ID", "62"), .init("India", "IN", "91"), .init("Pakistan", "PK", "92"),
    .init("Bangladesh", "BD", "880"), .init("Sri Lanka", "LK", "94"), .init("Nepal", "NP", "977"),
    .init("Australia", "AU", "61"), .init("New Zealand", "NZ", "64"),
    .init("Kuwait", "KW", "965"), .init("Qatar", "QA", "974"), .init("Bahrain", "BH", "973"),
    .init("United Arab Emirates", "AE", "971"), .init("Saudi Arabia", "SA", "966"),
    .init("Oman", "OM", "968"), .init("Jordan", "JO", "962"), .init("Israel", "IL", "972"),
    .init("Iraq", "IQ", "964"), .init("Lebanon", "LB", "961"), .init("Egypt", "EG", "20"),
    .init("Djibouti", "DJ", "253"),
    .init("South Africa", "ZA", "27"), .init("Nigeria", "NG", "234"), .init("Kenya", "KE", "254"),
    .init("Ghana", "GH", "233"), .init("Ethiopia", "ET", "251"), .init("Morocco", "MA", "212"),
    .init("Tunisia", "TN", "216"),
    .init("Brazil", "BR", "55"), .init("Argentina", "AR", "54"), .init("Chile", "CL", "56"),
    .init("Colombia", "CO", "57"), .init("Peru", "PE", "51"), .init("Ecuador", "EC", "593"),
    .init("Venezuela", "VE", "58"), .init("Panama", "PA", "507"), .init("Costa Rica", "CR", "506"),
    .init("Guatemala", "GT", "502"), .init("Honduras", "HN", "504"), .init("El Salvador", "SV", "503"),
    .init("Nicaragua", "NI", "505"),
]

/// `DIAL_CODES`: distinct, longest first, then lexicographic, so +35 never
/// shadows +351.
public let DIAL_CODES: [String] = Array(Set(PHONE_COUNTRIES.map(\.dial)))
    .sorted { $0.count != $1.count ? $0.count > $1.count : $0 < $1 }

public let NANP_DIGITS = 10
public let E164_MAX = 15

/// `CLEARANCES` ("" is "not recorded").
public let CLEARANCES: [String] = ["", "None", "Confidential", "Interim Secret", "Secret",
                                   "Interim Top Secret", "Top Secret", "TS/SCI"]

/// `WEAPONS`.
public let WEAPONS: [String] = ["M4", "M4A1", "M16A2", "M16A4", "M17", "M18", "M9", "M11",
                                "M249", "M240B", "M240L", "M2", "M2A1", "MK19",
                                "M320", "M203", "M136/AT4", "M141", "M72 LAW",
                                "M107", "M110", "M24", "M2010", "M500", "M590"]

/// `CLEARANCE_ALIASES`: spellings already in the column, mapped to the option.
public let CLEARANCE_ALIASES: [String: String] = [
    "ts": "Top Secret", "tssci": "TS/SCI", "ts-sci": "TS/SCI", "ts sci": "TS/SCI",
    "ts/sci": "TS/SCI", "top secret/sci": "TS/SCI", "top secret sci": "TS/SCI",
    "sci": "TS/SCI", "s": "Secret", "sec": "Secret", "c": "Confidential",
    "n/a": "None", "na": "None", "none": "None",
]

/// `US_STATES`: states, DC, territories, and the APO/FPO "states" AA/AE/AP.
public let US_STATES: [String] = ["", "AL", "AK", "AZ", "AR", "CA", "CO", "CT", "DE", "DC", "FL", "GA", "HI",
    "ID", "IL", "IN", "IA", "KS", "KY", "LA", "ME", "MD", "MA", "MI", "MN",
    "MS", "MO", "MT", "NE", "NV", "NH", "NJ", "NM", "NY", "NC", "ND", "OH",
    "OK", "OR", "PA", "RI", "SC", "SD", "TN", "TX", "UT", "VT", "VA", "WA",
    "WV", "WI", "WY",
    "AS", "GU", "MP", "PR", "VI",
    "AA", "AE", "AP"]

public let ADDRESS_FIELDS: [String] = ["address_street", "address_street2", "address_city",
                                       "address_state", "address_zip"]
public let NAME_FIELDS: [String] = ["last", "first", "emergency_name", "spouse_dependents", "next_of_kin"]
public let PROFILE_PHONE_IDS: [String] = ["phone", "emergency_phone"]
public let PROFILE_DATE_IDS: [String] = ["dob", "date_of_rank", "ets_date", "medical_date", "dental_date"]

// The JS regexes, with JS's ASCII meaning of \d and [A-Za-z] spelled out.
private let NAME_RE = "[A-Za-z][A-Za-z .,'\\-]*"
private let EMAIL_RE = "[^@\\s]+@[^@\\s]+\\.[A-Za-z]{2,}"
private let MOS_RE = "[0-9]{2,3}[A-Za-z]"
private let CITY_RE = "[A-Za-z][A-Za-z .'\\-]*"
private let ZIP_RE = "[0-9]{5}(-[0-9]{4})?"
private let MAX_LEN = 200, MAX_LEN_LONG = 2000

/// `hasLetters(value)`: an ASCII letter anywhere (a DSN, an extension).
public func hasLetters(_ value: String) -> Bool {
    value.contains { ch in
        guard let a = ch.asciiValue else { return false }
        return (a >= 65 && a <= 90) || (a >= 97 && a <= 122)
    }
}

private func digitsOnly(_ s: String) -> String { String(s.filter(isASCIIDigit)) }

/// `phoneSplit(value)`: (dial, national). No leading "+" means NANP ("1").
/// A "+" with a code not on the list gives dial "" (refuse, never guess).
public func phoneSplit(_ value: String) -> (dial: String, national: String) {
    let s = value.jsTrimmed
    if !s.hasPrefix("+") { return ("1", s) }
    let rest = Array(s.dropFirst())
    let digits = digitsOnly(String(rest))
    guard let dial = DIAL_CODES.first(where: { digits.hasPrefix($0) }) else { return ("", s) }
    var taken = 0, i = 0
    while i < rest.count && taken < dial.count {
        if isASCIIDigit(rest[i]) { taken += 1 }
        i += 1
    }
    return (dial, String(rest[i...]).jsTrimmed)
}

/// `phoneJoin(dial, national)`: the stored spelling; +1 carries no prefix.
public func phoneJoin(_ dial: String, _ national: String) -> String {
    let n = national.jsTrimmed
    if n.isEmpty || dial.isEmpty { return n }
    return dial == "1" ? n : "+\(dial) \(n)"
}

/// `maxNationalDigits(dial)`: 10 for +1, else E.164's 15 less the code.
public func maxNationalDigits(_ dial: String) -> Int {
    dial == "1" ? NANP_DIGITS : E164_MAX - dial.count
}

/// `nationalDigits(dial, national)`: the digits, with a NANP trunk "1" dropped.
public func nationalDigits(_ dial: String, _ national: String) -> String {
    var d = digitsOnly(national)
    if dial == "1" && d.count == 11 && d.hasPrefix("1") { d.removeFirst() }
    return d
}

/// `formatPhone(value)`.
public func formatPhone(_ value: String) -> String {
    let s = value.jsTrimmed
    if s.isEmpty || hasLetters(s) { return s }
    let (dial, national) = phoneSplit(s)
    if dial.isEmpty { return s }
    let d = Array(nationalDigits(dial, national))
    if dial == "1" {
        return d.count == NANP_DIGITS
            ? phoneJoin("1", "(\(String(d[0..<3]))) \(String(d[3..<6]))-\(String(d[6...]))") : s
    }
    return phoneJoin(dial, national.split(whereSeparator: { $0.isWhitespace }).joined(separator: " "))
}

/// `phoneE164(value)`: "+<dial><digits>" for a tel: link, or "".
public func phoneE164(_ value: String) -> String {
    let s = value.jsTrimmed
    if s.isEmpty || hasLetters(s) { return "" }
    let (dial, national) = phoneSplit(s)
    if dial.isEmpty { return "" }
    let d = nationalDigits(dial, national)
    if dial == "1" { return d.count == NANP_DIGITS ? "+1\(d)" : "" }
    return (d.count >= 4 && d.count <= maxNationalDigits(dial)) ? "+\(dial)\(d)" : ""
}

/// `isRealDate(s)`: a YYYY-MM-DD that exists, year 1900-2200.
public func isRealDate(_ s: String) -> Bool {
    guard isYMDShape(s) else { return false }
    let y = Int(s.prefix(4))!, m = Int(s.dropFirst(5).prefix(2))!, d = Int(s.suffix(2))!
    if m < 1 || m > 12 || d < 1 || y < 1900 || y > 2200 { return false }
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
    return d >= 1 && d <= [31, leap ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m - 1]
}

/// One weapon qualification in `weapons_qual`.
public struct WeaponQual: Sendable, Hashable, Codable {
    public var weapon: String
    public var date: String
    public init(weapon: String, date: String) { self.weapon = weapon; self.date = date }
}

/// A parsed JSON value. JSONDecoder keeps true/false apart from 1/0 on every
/// platform, which JSONSerialization's NSNumber does not.
private indirect enum JSONValue: Decodable {
    case null, bool(Bool), number(Double), string(String), array([JSONValue]), object([String: JSONValue])

    init(from decoder: Decoder) throws {
        let c = try decoder.singleValueContainer()
        if c.decodeNil() { self = .null }
        else if let b = try? c.decode(Bool.self) { self = .bool(b) }
        else if let n = try? c.decode(Double.self) { self = .number(n) }
        else if let s = try? c.decode(String.self) { self = .string(s) }
        else if let a = try? c.decode([JSONValue].self) { self = .array(a) }
        else { self = .object(try c.decode([String: JSONValue].self)) }
    }

    /// JS `String(x)`.
    var jsString: String {
        switch self {
        case .null: return "null"
        case .bool(let b): return b ? "true" : "false"
        case .number(let x):
            if x == x.rounded(), abs(x) < 1e21 { return String(Int64(x)) }
            return "\(x)"
        case .string(let s): return s
        case .array(let a): return a.map { v -> String in
            if case .null = v { return "" }
            return v.jsString
        }.joined(separator: ",")
        case .object: return "[object Object]"
        }
    }

    /// JS truthiness.
    var truthy: Bool {
        switch self {
        case .null: return false
        case .bool(let b): return b
        case .number(let x): return x != 0 && !x.isNaN
        case .string(let s): return !s.isEmpty
        case .array, .object: return true
        }
    }
}

/// JS `String(x || '')`.
private func jsStringOrEmpty(_ v: JSONValue?) -> String {
    guard let v, v.truthy else { return "" }
    return v.jsString
}

/// `parseWeapons(raw)`: [] for "", the rows for a JSON list of objects, or
/// nil for anything else (legacy prose, which is never an error).
public func parseWeapons(_ raw: String) -> [WeaponQual]? {
    let s = raw.jsTrimmed
    if s.isEmpty { return [] }
    guard let data = s.data(using: .utf8),
          let parsed = try? JSONDecoder().decode(JSONValue.self, from: data),
          case let .array(list) = parsed else { return nil }
    var out: [WeaponQual] = []
    for row in list {
        guard case let .object(obj) = row else { return nil }
        out.append(WeaponQual(weapon: jsStringOrEmpty(obj["weapon"]), date: jsStringOrEmpty(obj["date"])))
    }
    return out
}

/// `validateField(name, value)`: nil when the value is allowed (the JS
/// returns ''), else the message. Every field accepts "".
public func validateField(_ name: String, _ value: String?) -> String? {
    let s = (value ?? "").jsTrimmed
    if s.isEmpty { return nil }

    let limit = (name == "address" || name == "profile_notes") ? MAX_LEN_LONG : MAX_LEN
    // UTF-16 units, as JS counts (validation.py counts code points; JS is the stricter).
    if s.utf16.count > limit { return "Too long (max \(limit) characters)." }

    if PROFILE_PHONE_IDS.contains(name) {
        if hasLetters(s) { return nil }
        let (dial, national) = phoneSplit(s)
        if dial.isEmpty { return "Pick the country code from the list." }
        let d = nationalDigits(dial, national)
        if dial == "1" { return d.count == NANP_DIGITS ? nil : "A +1 number is exactly 10 digits." }
        let max = maxNationalDigits(dial)
        if d.count < 4 { return "Enter at least 4 digits after +\(dial)." }
        return d.count <= max ? nil : "At most \(max) digits after +\(dial)."
    }
    if name == "email" { return fullMatch(EMAIL_RE, s) ? nil : "Enter a valid email address." }
    if name == "dod_id" { return fullMatch("[0-9]{10}", s) ? nil : "DOD ID is exactly 10 digits." }
    if name == "mos" { return fullMatch(MOS_RE, s) ? nil : "MOS is 2-3 numbers then a letter, e.g. 11B or 155E." }
    if NAME_FIELDS.contains(name) {
        return fullMatch(NAME_RE, s) ? nil : "Letters, spaces, hyphens and apostrophes only."
    }
    if name == "address_city" {
        return fullMatch(CITY_RE, s) ? nil : "Letters, spaces, hyphens and apostrophes only."
    }
    if name == "address_state" { return US_STATES.contains(s) ? nil : "Choose a state from the list." }
    if name == "address_zip" { return fullMatch(ZIP_RE, s) ? nil : "ZIP is 5 digits, or 5+4 as 12345-6789." }
    if name == "clearance" { return CLEARANCES.contains(s) ? nil : "Choose a clearance from the list." }
    if PROFILE_DATE_IDS.contains(name) { return isRealDate(s) ? nil : "Enter a valid date." }
    if name == "weapons_qual" {
        guard let rows = parseWeapons(s) else { return nil }      // legacy: left alone
        for r in rows {
            if !WEAPONS.contains(r.weapon) { return "\(r.weapon.isEmpty ? "(blank)" : r.weapon) is not on the weapons list." }
            if !r.date.isEmpty && !isRealDate(r.date) { return "Enter a valid qualification date." }
        }
    }
    return nil
}

/// `normalizeField(name, value)`: the one spelling that gets stored. Runs
/// before `validateField`.
public func normalizeField(_ name: String, _ value: String?) -> String {
    let s = (value ?? "").jsTrimmed
    if s.isEmpty { return "" }
    if PROFILE_PHONE_IDS.contains(name) { return formatPhone(s) }
    if name == "mos" { return s.uppercased() }
    if name == "dod_id" { return fullMatch("[0-9\\s-]+", s) ? digitsOnly(s) : s }
    if name == "address_state" { return s.utf16.count == 2 ? s.uppercased() : s }
    if name == "address_zip" {
        let d = digitsOnly(s)
        if !fullMatch("[0-9\\s-]+", s) { return s }
        if d.count == 9 { return "\(d.prefix(5))-\(d.dropFirst(5))" }
        return d.count == 5 ? d : s
    }
    if name == "clearance" {
        let key = s.lowercased().split(whereSeparator: { $0.isWhitespace }).joined(separator: " ")
        if let alias = CLEARANCE_ALIASES[key] { return alias }
        return CLEARANCES.first { !$0.isEmpty && $0.lowercased() == key } ?? s
    }
    return s
}

/// `validation.validate_profile(updates)`: normalises every field in place
/// and returns (field, message) for each one still refused.
public func validateProfile(_ updates: inout [String: String]) -> [(field: String, message: String)] {
    var errors: [(field: String, message: String)] = []
    for field in updates.keys.sorted() {
        let v = normalizeField(field, updates[field])
        updates[field] = v
        if let msg = validateField(field, v) { errors.append((field, msg)) }
    }
    return errors
}
