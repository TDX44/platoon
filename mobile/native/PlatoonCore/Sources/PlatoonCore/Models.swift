import Foundation

// API models, shaped after what server.py actually returns.
//
// Decoding: every type maps its snake_case keys with explicit CodingKeys, so
// use a plain `JSONDecoder()` and leave `keyDecodingStrategy` at its default
// (`.useDefaultKeys`). Setting `.convertFromSnakeCase` would break the
// CodingKeys below.
//
// Tolerance: unknown keys are ignored, and every key except `id` may be
// missing, null, or of an unexpected type; such a key falls back to the
// default shown on the property (the same fallback the web client applies,
// e.g. `p.notes || ''`). Only a missing or non-integer `id` fails a decode.

extension KeyedDecodingContainer {
    /// The value, or nil when the key is missing, null, or not a `T`.
    func lenient<T: Decodable>(_ type: T.Type, _ key: Key) -> T? {
        (try? decodeIfPresent(type, forKey: key)) ?? nil
    }
}

// MARK: - Billing

/// `billing` on /api/me and /api/auth/sync (`_billing_payload()`, built from
/// `billing_rules.billing_state()`), and on a 402 body. Null for an account
/// attached to no unit.
public struct BillingInfo: Codable, Sendable, Hashable {
    /// COMPED | ACTIVE | PAST_DUE | TRIAL | GRACE | LOCKED
    public var state: String
    /// payment_required | trial_expired, or nil.
    public var reason: String?
    public var daysLeft: Int?
    public var trialEndsAt: String?
    public var graceEndsAt: String?
    public var extensionAvailable: Bool
    public var subscribed: Bool
    public var cancelAtPeriodEnd: Bool
    public var currentPeriodEnd: String?
    /// The app never shows prices (App Store rules); decoded only so nothing is lost.
    public var prices: [BillingPrice]
    public var portalAvailable: Bool

    public var isLocked: Bool { state == "LOCKED" }

    enum CodingKeys: String, CodingKey {
        case state, reason, subscribed, prices
        case daysLeft = "days_left"
        case trialEndsAt = "trial_ends_at"
        case graceEndsAt = "grace_ends_at"
        case extensionAvailable = "extension_available"
        case cancelAtPeriodEnd = "cancel_at_period_end"
        case currentPeriodEnd = "current_period_end"
        case portalAvailable = "portal_available"
    }

    public init(state: String, reason: String? = nil, daysLeft: Int? = nil, trialEndsAt: String? = nil,
                graceEndsAt: String? = nil, extensionAvailable: Bool = false, subscribed: Bool = false,
                cancelAtPeriodEnd: Bool = false, currentPeriodEnd: String? = nil,
                prices: [BillingPrice] = [], portalAvailable: Bool = false) {
        self.state = state; self.reason = reason; self.daysLeft = daysLeft
        self.trialEndsAt = trialEndsAt; self.graceEndsAt = graceEndsAt
        self.extensionAvailable = extensionAvailable; self.subscribed = subscribed
        self.cancelAtPeriodEnd = cancelAtPeriodEnd; self.currentPeriodEnd = currentPeriodEnd
        self.prices = prices; self.portalAvailable = portalAvailable
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        state = c.lenient(String.self, .state) ?? ""
        reason = c.lenient(String.self, .reason)
        daysLeft = c.lenient(Int.self, .daysLeft)
        trialEndsAt = c.lenient(String.self, .trialEndsAt)
        graceEndsAt = c.lenient(String.self, .graceEndsAt)
        extensionAvailable = c.lenient(Bool.self, .extensionAvailable) ?? false
        subscribed = c.lenient(Bool.self, .subscribed) ?? false
        cancelAtPeriodEnd = c.lenient(Bool.self, .cancelAtPeriodEnd) ?? false
        currentPeriodEnd = c.lenient(String.self, .currentPeriodEnd)
        prices = c.lenient([BillingPrice].self, .prices) ?? []
        portalAvailable = c.lenient(Bool.self, .portalAvailable) ?? false
    }
}

public struct BillingPrice: Codable, Sendable, Hashable {
    public var lookupKey: String
    /// Minor units (cents), Stripe's `unit_amount`.
    public var amount: Int?
    public var interval: String
    public var currency: String

    enum CodingKeys: String, CodingKey {
        case amount, interval, currency
        case lookupKey = "lookup_key"
    }

    public init(lookupKey: String, amount: Int?, interval: String, currency: String) {
        self.lookupKey = lookupKey; self.amount = amount; self.interval = interval; self.currency = currency
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        lookupKey = c.lenient(String.self, .lookupKey) ?? ""
        amount = c.lenient(Int.self, .amount)
        interval = c.lenient(String.self, .interval) ?? ""
        currency = c.lenient(String.self, .currency) ?? ""
    }
}

// MARK: - Me

/// GET /api/me and POST /api/auth/sync: `_user_json()` plus `invited_by`,
/// `platform_admin`, `quick_add`, `billing`, and (sync only, when an invite
/// was presented and not redeemed) `invite_status`.
public struct Me: Codable, Sendable, Hashable {
    public var id: Int
    public var username: String
    public var email: String
    public var fullName: String
    public var unitId: Int?
    public var unitName: String
    public var unitSlug: String
    /// "owner" | "leader"; nil for an account attached nowhere.
    public var role: String?
    public var rootId: Int?
    public var isActive: Bool
    /// The organization's IANA zone: the duty day. Feed it to `DutyDay`.
    public var timezone: String
    public var needsUnit: Bool
    public var invitedBy: String
    public var platformAdmin: Bool
    public var quickAdd: Bool
    public var billing: BillingInfo?
    /// Why a presented invite was not redeemed (e.g. "used", "expired"); sync only.
    public var inviteStatus: String?

    enum CodingKeys: String, CodingKey {
        case id, username, email, role, timezone, billing
        case fullName = "full_name"
        case unitId = "unit_id"
        case unitName = "unit_name"
        case unitSlug = "unit_slug"
        case rootId = "root_id"
        case isActive = "is_active"
        case needsUnit = "needs_unit"
        case invitedBy = "invited_by"
        case platformAdmin = "platform_admin"
        case quickAdd = "quick_add"
        case inviteStatus = "invite_status"
    }

    public init(id: Int, username: String = "", email: String = "", fullName: String = "",
                unitId: Int? = nil, unitName: String = "", unitSlug: String = "", role: String? = nil,
                rootId: Int? = nil, isActive: Bool = true, timezone: String = DutyDay.fallbackTimeZone,
                needsUnit: Bool = false, invitedBy: String = "", platformAdmin: Bool = false,
                quickAdd: Bool = false, billing: BillingInfo? = nil, inviteStatus: String? = nil) {
        self.id = id; self.username = username; self.email = email; self.fullName = fullName
        self.unitId = unitId; self.unitName = unitName; self.unitSlug = unitSlug; self.role = role
        self.rootId = rootId; self.isActive = isActive; self.timezone = timezone
        self.needsUnit = needsUnit; self.invitedBy = invitedBy; self.platformAdmin = platformAdmin
        self.quickAdd = quickAdd; self.billing = billing; self.inviteStatus = inviteStatus
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(Int.self, forKey: .id)
        username = c.lenient(String.self, .username) ?? ""
        email = c.lenient(String.self, .email) ?? ""
        fullName = c.lenient(String.self, .fullName) ?? ""
        unitId = c.lenient(Int.self, .unitId)
        unitName = c.lenient(String.self, .unitName) ?? ""
        unitSlug = c.lenient(String.self, .unitSlug) ?? ""
        role = c.lenient(String.self, .role)
        rootId = c.lenient(Int.self, .rootId)
        isActive = c.lenient(Bool.self, .isActive) ?? true
        timezone = c.lenient(String.self, .timezone) ?? DutyDay.fallbackTimeZone
        // The server derives needs_unit from unit_id; do the same if it is absent.
        needsUnit = c.lenient(Bool.self, .needsUnit) ?? (unitId == nil)
        invitedBy = c.lenient(String.self, .invitedBy) ?? ""
        platformAdmin = c.lenient(Bool.self, .platformAdmin) ?? false
        quickAdd = c.lenient(Bool.self, .quickAdd) ?? false
        billing = c.lenient(BillingInfo.self, .billing)
        inviteStatus = c.lenient(String.self, .inviteStatus)
    }
}

// MARK: - Unit

/// `logo` on a unit: the nearest unit up the tree that has one, or nil.
public struct UnitLogo: Codable, Sendable, Hashable {
    /// The unit whose logo this is (possibly an ancestor).
    public var unitId: Int
    /// Short content hash; cache-bust `GET /api/units/<unitId>/logo?v=<v>`.
    public var v: String
    public var name: String

    enum CodingKeys: String, CodingKey {
        case v, name
        case unitId = "unit_id"
    }

    public init(unitId: Int, v: String, name: String) {
        self.unitId = unitId; self.v = v; self.name = name
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        unitId = try c.decode(Int.self, forKey: .unitId)
        v = c.lenient(String.self, .v) ?? ""
        name = c.lenient(String.self, .name) ?? ""
    }
}

/// One item of GET /api/units (`_unit_json()` plus `present`/`unaccounted`).
/// The listing is the caller's subtree, flat, with parent pointers.
///
/// Named `OrgUnit`, not `Unit`: Foundation already has a `Unit` class
/// (NSUnit), and the two collide in any file that imports both modules.
public struct OrgUnit: Codable, Sendable, Hashable, Identifiable {
    public var id: Int
    public var parentId: Int?
    /// Not sent by GET /api/units today; kept optional for other routes.
    public var rootId: Int?
    /// company | platoon | squad | team | section | detachment | flight | crew
    public var kind: String
    public var name: String
    public var slug: String
    /// Personnel directly in this unit (not the subtree).
    public var count: Int?
    /// Today's present / unaccounted, this unit's own people only; nil when
    /// the listing did not carry them (`unitTodayCounts` then answers nil).
    public var present: Int?
    public var unaccounted: Int?
    public var logo: UnitLogo?

    enum CodingKeys: String, CodingKey {
        case id, kind, name, slug, count, present, unaccounted, logo
        case parentId = "parent_id"
        case rootId = "root_id"
    }

    public init(id: Int, parentId: Int? = nil, rootId: Int? = nil, kind: String = "platoon",
                name: String = "", slug: String = "", count: Int? = nil, present: Int? = nil,
                unaccounted: Int? = nil, logo: UnitLogo? = nil) {
        self.id = id; self.parentId = parentId; self.rootId = rootId; self.kind = kind
        self.name = name; self.slug = slug; self.count = count; self.present = present
        self.unaccounted = unaccounted; self.logo = logo
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(Int.self, forKey: .id)
        parentId = c.lenient(Int.self, .parentId)
        rootId = c.lenient(Int.self, .rootId)
        kind = c.lenient(String.self, .kind) ?? ""
        name = c.lenient(String.self, .name) ?? ""
        slug = c.lenient(String.self, .slug) ?? ""
        count = c.lenient(Int.self, .count)
        present = c.lenient(Int.self, .present)
        unaccounted = c.lenient(Int.self, .unaccounted)
        logo = c.lenient(UnitLogo.self, .logo)
    }
}

// MARK: - Absence

/// A `scheduled_events` row: an item of `Person.scheduledEvents` and of
/// GET /api/personnel/<id>/absences (`AbsencesResponse.absences`).
public struct Absence: Codable, Sendable, Hashable, Identifiable {
    public var id: Int
    public var personId: Int
    public var unitId: Int?
    public var rootId: Int?
    /// tdy | leave | pass | other | ftr | late | excused
    public var status: String
    /// YYYY-MM-DD, or "" (open-ended).
    public var fromDate: String
    public var toDate: String
    public var notes: String
    /// "YYYY-MM-DD HH:MM:SS" on the organization's clock.
    public var createdAt: String
    /// scheduled | active | completed
    public var state: String
    /// 32 hex characters when the absence is one of a repeating series.
    public var seriesId: String?
    public var location: String

    enum CodingKeys: String, CodingKey {
        case id, status, notes, state, location
        case personId = "person_id"
        case unitId = "unit_id"
        case rootId = "root_id"
        case fromDate = "from_date"
        case toDate = "to_date"
        case createdAt = "created_at"
        case seriesId = "series_id"
    }

    public init(id: Int, personId: Int, unitId: Int? = nil, rootId: Int? = nil, status: String,
                fromDate: String = "", toDate: String = "", notes: String = "", createdAt: String = "",
                state: String = "scheduled", seriesId: String? = nil, location: String = "") {
        self.id = id; self.personId = personId; self.unitId = unitId; self.rootId = rootId
        self.status = status; self.fromDate = fromDate; self.toDate = toDate; self.notes = notes
        self.createdAt = createdAt; self.state = state; self.seriesId = seriesId; self.location = location
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(Int.self, forKey: .id)
        personId = c.lenient(Int.self, .personId) ?? 0
        unitId = c.lenient(Int.self, .unitId)
        rootId = c.lenient(Int.self, .rootId)
        status = c.lenient(String.self, .status) ?? ""
        fromDate = c.lenient(String.self, .fromDate) ?? ""
        toDate = c.lenient(String.self, .toDate) ?? ""
        notes = c.lenient(String.self, .notes) ?? ""
        createdAt = c.lenient(String.self, .createdAt) ?? ""
        state = c.lenient(String.self, .state) ?? "scheduled"
        seriesId = c.lenient(String.self, .seriesId)
        location = c.lenient(String.self, .location) ?? ""
    }
}

/// GET /api/personnel/<id>/absences: `{"absences": [...]}`, newest first.
public struct AbsencesResponse: Codable, Sendable, Hashable {
    public var absences: [Absence]

    public init(absences: [Absence]) { self.absences = absences }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        absences = c.lenient([Absence].self, .absences) ?? []
    }

    enum CodingKeys: String, CodingKey { case absences }
}

// MARK: - Person

/// One item of GET /api/personnel?unit=<id>: a `personnel` row plus its live
/// (`state != 'completed'`) `scheduled_events`.
///
/// The web client renames `from_date`/`to_date` to `p.from`/`p.to`; here they
/// keep the server's names as `fromDate`/`toDate`. rank/last/first/notes are
/// nullable columns (an imported row can hold NULL) and decode as "".
public struct Person: Codable, Sendable, Hashable, Identifiable {
    public var id: Int
    public var rank: String
    public var last: String
    public var first: String
    public var unitId: Int
    public var rootId: Int?
    /// "present" or an absence status (the cache of the one current absence).
    public var status: String
    public var notes: String
    public var fromDate: String
    public var toDate: String
    /// The duty day this soldier was last marked present, or "".
    public var presentDate: String
    /// "Doesn't attend formation": skipped by formation mode, still on the roster.
    public var noFormation: Bool
    /// Live rows, all states but completed. The web roster shows only the
    /// `state == "scheduled"` ones as upcoming (`upcomingEvents`).
    public var scheduledEvents: [Absence]

    /// The web client's `scheduled_events` after `load()`'s filter.
    public var upcomingEvents: [Absence] { scheduledEvents.filter { $0.state == "scheduled" } }

    enum CodingKeys: String, CodingKey {
        case id, rank, last, first, status, notes
        case unitId = "unit_id"
        case rootId = "root_id"
        case fromDate = "from_date"
        case toDate = "to_date"
        case presentDate = "present_date"
        case noFormation = "no_formation"
        case scheduledEvents = "scheduled_events"
    }

    public init(id: Int, rank: String = "", last: String = "", first: String = "", unitId: Int = 0,
                rootId: Int? = nil, status: String = "present", notes: String = "", fromDate: String = "",
                toDate: String = "", presentDate: String = "", noFormation: Bool = false,
                scheduledEvents: [Absence] = []) {
        self.id = id; self.rank = rank; self.last = last; self.first = first; self.unitId = unitId
        self.rootId = rootId; self.status = status; self.notes = notes; self.fromDate = fromDate
        self.toDate = toDate; self.presentDate = presentDate; self.noFormation = noFormation
        self.scheduledEvents = scheduledEvents
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        id = try c.decode(Int.self, forKey: .id)
        rank = c.lenient(String.self, .rank) ?? ""
        last = c.lenient(String.self, .last) ?? ""
        first = c.lenient(String.self, .first) ?? ""
        unitId = c.lenient(Int.self, .unitId) ?? 0
        rootId = c.lenient(Int.self, .rootId)
        // A NULL status is not "present" to the web client either: it lands in
        // `known` at formation and in Other on the report, as "" does.
        status = c.lenient(String.self, .status) ?? ""
        notes = c.lenient(String.self, .notes) ?? ""
        fromDate = c.lenient(String.self, .fromDate) ?? ""
        toDate = c.lenient(String.self, .toDate) ?? ""
        presentDate = c.lenient(String.self, .presentDate) ?? ""
        noFormation = c.lenient(Bool.self, .noFormation) ?? false
        scheduledEvents = c.lenient([Absence].self, .scheduledEvents) ?? []
    }
}

/// The reply to `PUT /api/personnel/<id>`: the soldier's row (without
/// `scheduled_events`), and for a guarded mark that was not applied,
/// `skipped` with the reason.
public struct PersonReply: Decodable, Sendable, Hashable {
    public var person: Person
    public var skipped: Bool
    /// "away" | "already_accounted"
    public var skipReason: String?

    enum CodingKeys: String, CodingKey {
        case skipped
        case skipReason = "skip_reason"
    }

    public init(from decoder: Decoder) throws {
        person = try Person(from: decoder)
        let c = try decoder.container(keyedBy: CodingKeys.self)
        skipped = c.lenient(Bool.self, .skipped) ?? false
        skipReason = c.lenient(String.self, .skipReason)
    }
}

/// GET /api/settings?unit=<id>, the parts the app reads. The TDY lists are in
/// the order the unit put them in, which is the order to show them in.
public struct UnitSettings: Codable, Sendable, Hashable {
    public var tdySchools: [String]
    public var tdyLocations: [String]
    public var timezone: String?

    enum CodingKeys: String, CodingKey {
        case timezone
        case tdySchools = "tdy_schools"
        case tdyLocations = "tdy_locations"
    }

    public init(tdySchools: [String] = [], tdyLocations: [String] = [], timezone: String? = nil) {
        self.tdySchools = tdySchools; self.tdyLocations = tdyLocations; self.timezone = timezone
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        tdySchools = c.lenient([String].self, .tdySchools) ?? []
        tdyLocations = c.lenient([String].self, .tdyLocations) ?? []
        timezone = c.lenient(String.self, .timezone)
    }
}

// MARK: - Errors

/// The body of an error response: `{"error": "...", "field"?: "...", "code"?: "..."}`.
/// A 402 also carries `billing`; a 403 with `code == "account_inactive"`
/// carries `is_active: false`.
public struct APIErrorBody: Codable, Sendable, Hashable, Error {
    /// The text, or a code when there is a `message`.
    public var error: String
    public var message: String?
    public var field: String?
    public var code: String?
    public var billing: BillingInfo?
    public var isActive: Bool?

    public var isAccountInactive: Bool { code == "account_inactive" }
    /// The 402's `error` value.
    public var isSubscriptionRequired: Bool { error == "subscription_required" }

    enum CodingKeys: String, CodingKey {
        case error, message, field, code, billing
        case isActive = "is_active"
    }

    public init(error: String, field: String? = nil, code: String? = nil,
                billing: BillingInfo? = nil, isActive: Bool? = nil) {
        self.error = error; self.field = field; self.code = code; self.billing = billing; self.isActive = isActive
    }

    public init(from decoder: Decoder) throws {
        let c = try decoder.container(keyedBy: CodingKeys.self)
        error = c.lenient(String.self, .error) ?? ""
        message = c.lenient(String.self, .message)
        field = c.lenient(String.self, .field)
        code = c.lenient(String.self, .code)
        billing = c.lenient(BillingInfo.self, .billing)
        isActive = c.lenient(Bool.self, .isActive)
    }
}
