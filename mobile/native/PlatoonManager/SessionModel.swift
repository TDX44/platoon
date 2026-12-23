import Foundation
import Observation
import PlatoonCore

/// The app's state machine: which screen is showing, and the signed-in
/// account behind it. Everything that can sign the user out goes through here.
@Observable
@MainActor
final class SessionModel {
    enum State {
        /// No Clerk publishable key in this build (project.yml placeholder).
        case notConfigured
        case loading
        case signedOut
        /// Signed in, attached to no unit (`needs_unit`).
        case needsUnit
        /// Signed in, attached to nothing, and the invite presented was not
        /// redeemed; the associated value is `/api/auth/sync`'s `invite_status`.
        case inviteDead(String)
        /// 402: the subscription isn't active.
        case locked
        /// 403 `account_inactive`.
        case inactive
        /// Server or network unreachable after retries. Signed in still.
        case unavailable(String)
        case ready(Me)
    }

    private(set) var state: State = .loading
    /// The caller's subtree with today's counts, from `GET /api/units`: loaded
    /// with the session, refreshed by the home screen.
    private(set) var units: [OrgUnit] = []
    /// Why the last refresh of `units` failed; nil once one works.
    private(set) var unitsError: String?
    /// When `units` was last answered by the server.
    private(set) var unitsLoadedAt: Date?
    /// The organization's duty day, YYYY-MM-DD. Moves on by itself: `tick()`.
    private(set) var today: String
    /// The organization's zone, from `/api/me` and every `GET /api/settings`
    /// (an owner can change it while the app is open).
    private(set) var dutyDay: DutyDay
    /// Counts settled saves; the home screen reloads its counts when it moves.
    private(set) var savesSettled = 0
    /// Messages about saves, shown over whichever screen is open. A new one after
    /// each sign-out: a save that ends later speaks to the one it began with, not
    /// to whoever signs in next.
    private(set) var notices = Notices()
    /// Counts returns to the app and new duty days: what is on screen is loaded
    /// again when it moves.
    private(set) var wakes = 0
    /// The server says quick add is not there for this account after all.
    private var quickAddIsGone = false
    /// The reports saved on the server, and which texts this account saved today.
    @ObservationIgnored private(set) lazy var reports = ReportHistory(session: self)
    /// What the phone remembers about an account, each under its own key.
    @ObservationIgnored let defaults: UserDefaults
    /// One store per unit for the life of the session, so a save still in
    /// flight when its screen closes is there when it is opened again.
    @ObservationIgnored private var rosters: [Int: RosterStore] = [:]
    @ObservationIgnored private var unitsRequest = 0
    @ObservationIgnored private let clock: @Sendable () -> Date
    /// A message for the sign-in screen after the app signed the user out on
    /// its own (the server refused a session Clerk had just issued). Cleared
    /// by the next sign-in attempt.
    private(set) var notice: String?

    /// True while bootstrap() runs; a second call meanwhile is dropped.
    @ObservationIgnored private var isBootstrapping = false

    static let rejectedSessionNotice =
        "Signed in, but Platoon Manager rejected the session. Try again, or contact support."

    let auth: any AuthProvider
    let api: APIClient

    init(auth: any AuthProvider, transport: any Transport = URLSession.inMemory,
         baseURL: URL = AppConfig.apiBaseURL, backoffSeconds: [Double] = [1, 2, 4], defaults: UserDefaults = .standard,
         clock: @escaping @Sendable () -> Date = { Date() }) {
        self.auth = auth
        self.clock = clock
        self.defaults = defaults
        self.api = APIClient(baseURL: baseURL, transport: transport, backoffSeconds: backoffSeconds,
                             tokenProvider: { try await auth.token(forceRefresh: $0) })
        let duty = DutyDay(timeZoneIdentifier: DutyDay.fallbackTimeZone, clock: clock)
        dutyDay = duty
        today = duty.today()
        if !auth.isConfigured { state = .notConfigured }
    }

    // MARK: - Lifecycle

    /// Called once at launch: wait for Clerk to restore any saved session,
    /// then either sign in to the server or show the sign-in screen.
    func start() async {
        guard auth.isConfigured else {
            state = .notConfigured
            return
        }
        if await auth.hasSession() {
            await bootstrap()
        } else {
            state = .signedOut
        }
    }

    /// Called by the sign-in screen once Clerk reports a complete sign-in.
    func didSignIn() async {
        await bootstrap()
    }

    /// `POST /api/auth/sync` (creates or attaches the local user row, exactly
    /// as the web's syncClerkUser() does), then `GET /api/me`, then for an
    /// attached account `GET /api/units`, whose 402 is how a locked account
    /// is found (`/api/me` itself is exempt from the billing gate).
    func bootstrap() async {
        guard !isBootstrapping else { return }
        isBootstrapping = true
        defer { isBootstrapping = false }

        let previous = state
        state = .loading

        // index.html's syncClerkUser(): `if (!activeClerk.user) return null`.
        // Never post a sync without a Clerk user: it would be an empty body.
        let account = await auth.account()
        if Task.isCancelled {
            restore(after: previous)
            return
        }
        guard let account else {
            state = .unavailable("Your account details didn't load. Check your connection and try again.")
            return
        }

        do {
            // The sync answers with the same account JSON as /api/me plus
            // `invite_status` when a presented invite was not redeemed.
            let sync: Me = try await api.sync("/api/auth/sync", body: account)
            let me: Me = try await api.get("/api/me")
            adopt(timezone: me.timezone)
            if me.needsUnit {
                if let inviteStatus = sync.inviteStatus, !inviteStatus.isEmpty {
                    state = .inviteDead(inviteStatus)
                } else {
                    state = .needsUnit
                }
                return
            }
            units = try await api.get("/api/units")
            rosters = [:]
            quickAddIsGone = false
            unitsLoadedAt = clock()
            unitsError = nil
            state = .ready(me)
        } catch is CancellationError {
            restore(after: previous)
        } catch APIError.unauthorized {
            // Clerk signed the user in, but the server refused the token even
            // after a fresh one (e.g. an `azp` it does not accept). Say so
            // instead of dropping them back on sign-in without a word.
            notice = Self.rejectedSessionNotice
            await signOut()
        } catch {
            if let message = await absorb(error) {
                state = .unavailable(message)
            }
        }
    }

    func clearNotice() {
        notice = nil
    }

    /// A cancelled bootstrap must not leave the spinner up for ever: go back
    /// to the screen it started from, or, when that was the spinner itself
    /// (launch), to a screen with a Try again button.
    private func restore(after previous: State) {
        if case .loading = previous {
            state = .unavailable("Loading was interrupted. Try again.")
        } else {
            state = previous
        }
    }

    func signOut() async {
        state = .loading
        await auth.signOut()
        forgetData()
        state = .signedOut
    }

    /// Drops the unit's data with the session it belonged to.
    private func forgetData() {
        units = []
        unitsError = nil
        rosters = [:]
        reports.forget()
        notices.retire()
        notices = Notices()
    }

    // MARK: - The duty day

    /// Called every few seconds while the app is open, and on returning to it.
    /// True when the duty day changed: yesterday's present marks no longer
    /// count and absences have started and ended, so everything is reloaded.
    @discardableResult
    func tick() -> Bool {
        let now = dutyDay.today()
        guard now != today else { return false }
        today = now
        return true
    }

    /// The organization's clock can change under an open app.
    func adopt(timezone: String?) {
        guard let timezone, !timezone.isEmpty, timezone != dutyDay.timeZone.identifier else { return }
        dutyDay = DutyDay(timeZoneIdentifier: timezone, clock: clock)
        tick()
    }

    // MARK: - Units and rosters

    /// The signed-in account; nil outside the signed-in app.
    var accountId: Int? {
        if case .ready(let me) = state { return me.id }
        return nil
    }

    var unitTree: UnitTree { UnitTree(units) }

    /// Whether to offer quick add at all (`/api/me`'s `quick_add`).
    var offersQuickAdd: Bool {
        if case .ready(let me) = state { return me.quickAdd && !quickAddIsGone }
        return false
    }

    func quickAddGone() { quickAddIsGone = true }

    /// The unit somebody belongs to, on a list that covers more than one; HQ for
    /// anybody directly in `listUnit`, as on the report.
    func subUnit(_ unitId: Int, on listUnit: Int) -> String? {
        let tree = unitTree
        guard !tree.unitChildren(listUnit).isEmpty else { return nil }
        return unitId == listUnit ? "HQ" : tree.unitById(unitId)?.name
    }

    func roster(for unitId: Int) -> RosterStore {
        if let store = rosters[unitId] { return store }
        let store = RosterStore(unitId: unitId, session: self)
        rosters[unitId] = store
        return store
    }

    /// Returns once no roster has a save under way. A soldier can be being saved
    /// from another unit's roster than the one a report is about.
    func savesFinished() async {
        while rosters.values.contains(where: { !$0.saving.isEmpty }) {
            try? await Task.sleep(for: .milliseconds(50))
            if Task.isCancelled { return }
        }
    }

    /// Today's counts, or nil when they are from before midnight: "everyone
    /// accounted for" yesterday says nothing about this morning.
    func todayCounts(_ unitId: Int) -> TodayCounts? {
        guard let unitsLoadedAt, dutyDay.string(for: unitsLoadedAt) == today else { return nil }
        return unitTree.unitTodayCounts(unitId)
    }

    /// `GET /api/units` again, for the home screen's counts. A failure keeps
    /// what is on screen and says how old it is.
    func refreshUnits() async {
        unitsRequest += 1
        let request = unitsRequest
        do {
            let fresh: [OrgUnit] = try await api.get("/api/units")
            guard request == unitsRequest else { return }
            units = fresh
            unitsLoadedAt = clock()
            unitsError = nil
        } catch {
            let message = await absorb(error)
            if let message, request == unitsRequest { unitsError = message }
        }
    }

    /// Back in the app, or a new duty day.
    func woke() { wakes += 1 }

    /// A save changed somebody, so the home screen's counts and every open list
    /// they are on are behind.
    func countsChanged() { savesSettled += 1 }

    /// Applies the errors that change which screen is showing (401, 402, 403
    /// inactive) and returns nil for those. Anything else comes back as a
    /// message for the current screen to show; it never signs anybody out.
    func absorb(_ error: Error) async -> String? {
        if error is CancellationError { return nil }
        guard let apiError = error as? APIError else { return error.localizedDescription }
        switch apiError {
        case .unauthorized, .noSession:
            await signOut()
            return nil
        case .locked:
            forgetData()
            state = .locked
            return nil
        case .inactive:
            forgetData()
            state = .inactive
            return nil
        default:
            return apiError.localizedDescription
        }
    }
}
