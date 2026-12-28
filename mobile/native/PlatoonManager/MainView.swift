import PlatoonCore
import SwiftUI

/// Where the signed-in app can go.
enum Route: Hashable {
    case unit(Int)
    /// A soldier, seen from the roster of the unit they were opened on.
    case soldier(id: Int, unitId: Int)
    /// The reports saved for a unit and those below it, and one of them.
    case history(unitId: Int)
    case savedReport(id: Int, unitId: Int)
    case directory(unitId: Int)
    case availability(unitId: Int)
    case duty(unitId: Int)
    /// Full accountability: the open check covering a unit, or starting one.
    case fullAccountability(unitId: Int)
    case check(id: Int, unitId: Int)
    case checkHistory(unitId: Int)

    var unitId: Int {
        switch self {
        case .unit(let id): return id
        case .soldier(_, let unitId), .history(let unitId), .savedReport(_, let unitId),
             .directory(let unitId), .availability(let unitId), .duty(let unitId),
             .fullAccountability(let unitId), .check(_, let unitId), .checkHistory(let unitId): return unitId
        }
    }
}

/// What is done to a whole roster, over whichever screen it was started from.
enum RosterTask {
    case formation(unitId: Int)
    case report(unitId: Int)
    case quickAdd(unitId: Int)
}

/// The signed-in app: the home screen, or straight to the roster for a leader
/// with one unit, and what keeps either current while it is open.
struct MainView: View {
    @Environment(SessionModel.self) private var session
    @Environment(\.scenePhase) private var scenePhase
    let me: Me

    @State private var path: [Route] = []
    @State private var wasInBackground = false
    @State private var formation: FormationModel?
    @State private var report: ReportModel?
    @State private var quickAdd: QuickAddModel?
    @State private var showsNotifications = false

    /// Decided by the units the session started with, so a refresh can't swap
    /// the root out from under an open form.
    private let rootUnit: Int
    private let hasHome: Bool

    init(me: Me, units: [OrgUnit]) {
        self.me = me
        rootUnit = me.unitId ?? units.first?.id ?? 0
        hasHome = units.count > 1
    }

    private var onHome: Bool { hasHome && path.isEmpty }

    var body: some View {
        NavigationStack(path: $path) {
            Group {
                if hasHome {
                    HomeView(me: me, topId: rootUnit, open: { path.append($0) }, start: start)
                } else {
                    RosterView(store: session.roster(for: rootUnit), open: { path.append($0) }, start: start)
                }
            }
            .toolbar { ToolbarItem(placement: .topBarTrailing) { AccountMenu(me: me) { showsNotifications = true } } }
            .navigationDestination(for: Route.self) { route in
                switch route {
                case .unit(let id): RosterView(store: session.roster(for: id), open: { path.append($0) }, start: start)
                case .soldier(let id, let unitId): SoldierView(store: session.roster(for: unitId), personId: id)
                case .history(let unitId): ReportHistoryView(unitId: unitId, open: { path.append($0) })
                case .savedReport(let id, _): SavedReportView(id: id)
                case .directory(let unitId): DirectoryView(session: session, unitId: unitId) { path.append($0) }
                case .availability(let unitId): AvailabilityView(session: session, unitId: unitId) { path.append($0) }
                case .duty(let unitId): DutyView(store: session.roster(for: unitId)) { path.append($0) }
                case .fullAccountability(let unitId): FullAccountabilityView(session: session, unitId: unitId) { path.append($0) }
                case .check(let id, let unitId): CheckView(session: session, checkId: id, unitId: unitId) { path.append($0) }
                case .checkHistory(let unitId): CheckHistoryView(session: session, unitId: unitId)
                }
            }
        }
        .fullScreenCover(item: $formation) { FormationView(model: $0) { formation = nil } }
        .sheet(item: $report) { ReportView(model: $0) { report = nil } }
        .sheet(item: $quickAdd) { QuickAddView(model: $0) { quickAdd = nil } }
        .sheet(isPresented: $showsNotifications) { NotificationsView(session: session) }
        .task {
            while !Task.isCancelled {
                session.tick()
                try? await Task.sleep(for: .seconds(15))
            }
        }
        // Midnight: marks from yesterday no longer count, absences move.
        .onChange(of: session.today) { Task { await refreshVisible() } }
        .onChange(of: scenePhase) { _, phase in
            if phase == .background { wasInBackground = true }
            guard phase == .active, wasInBackground else { return }
            wasInBackground = false
            session.tick()
            Task { await refreshVisible() }
        }
        .onChange(of: path) { _, _ in if onHome { Task { await session.refreshUnits() } } }
        .onChange(of: session.savesSettled) { if onHome { Task { await session.refreshUnits() } } }
    }

    /// Formation from the home screen opens the roster under it, which is where
    /// the leader lands afterwards. (The roster is also what coming back from the
    /// background refreshes, under an open formation too.)
    private func start(_ task: RosterTask) {
        switch task {
        case .formation(let unitId):
            guard formation == nil else { return }
            if onHome { path.append(.unit(unitId)) }
            formation = FormationModel(store: session.roster(for: unitId))
        case .report(let unitId):
            guard report == nil else { return }
            report = ReportModel(store: session.roster(for: unitId))
        case .quickAdd(let unitId):
            guard quickAdd == nil, session.offersQuickAdd else { return }
            quickAdd = QuickAddModel(store: session.roster(for: unitId))
        }
    }

    private func refreshVisible() async {
        session.woke()
        if onHome {
            await session.refreshUnits()
        } else {
            await session.roster(for: path.last?.unitId ?? rootUnit).refresh()
        }
    }
}

/// Who is signed in, and the way out. No "open the website" entry: App Review
/// 3.1.1 (the site shows billing and pricing).
struct AccountMenu: View {
    @Environment(SessionModel.self) private var session
    let me: Me
    let openNotifications: () -> Void
    @State private var confirmsSignOut = false

    var body: some View {
        Menu {
            Section(me.fullName.isEmpty ? me.username : me.fullName) {
                Button(action: openNotifications) { Label("Email notifications", systemImage: "envelope") }
                Button(role: .destructive) { confirmsSignOut = true } label: {
                    Label("Sign out", systemImage: "rectangle.portrait.and.arrow.right")
                }
            }
            #if DEBUG
            DemoMenu()
            #endif
        } label: {
            Image(systemName: "person.crop.circle")
        }
        .accessibilityLabel("Account")
        // One slip of the thumb below Email notifications, at formation, with a
        // password to type.
        .alert("Sign out?", isPresented: $confirmsSignOut) {
            Button("Sign out", role: .destructive) { Task { await session.signOut() } }
            Button("Stay signed in", role: .cancel) {}
        } message: {
            Text("You'll have to sign in again to see your roster.")
        }
    }
}

/// What the app says about saves, at the bottom of whichever screen is open:
/// near the thumb that has to press Undo.
struct NoticeBar: View {
    let notices: Notices
    @Environment(\.accessibilityReduceMotion) private var reduceMotion

    var body: some View {
        VStack(spacing: 8) {
            if !notices.problems.isEmpty { problems }
            if let toast = notices.toast {
                toastView(toast)
                    .task(id: toast.id) {
                        // Longer with VoiceOver, which has to read it first.
                        let seconds = UIAccessibility.isVoiceOverRunning ? 20 : 6
                        try? await Task.sleep(for: .seconds(seconds))
                        if !Task.isCancelled { notices.clearToast(toast.id) }
                    }
            }
        }
        // Over the list, so past this it would hide the list and still be cut off.
        .dynamicTypeSize(...DynamicTypeSize.accessibility1)
        .padding(.horizontal, 12)
        .padding(.bottom, notices.toast == nil && notices.problems.isEmpty ? 0 : 8)
        .animation(reduceMotion ? nil : .easeOut(duration: 0.2), value: notices.toast?.id)
        .animation(reduceMotion ? nil : .easeOut(duration: 0.2), value: notices.problems)
    }

    private func toastView(_ toast: Notices.Toast) -> some View {
        HStack(spacing: 8) {
            Text(toast.text)
                .font(.subheadline)
                .frame(maxWidth: .infinity, alignment: .leading)
            if let undo = toast.undo {
                Button("Undo") {
                    notices.clearToast(toast.id)
                    undo()
                }
                .font(.subheadline.bold())
                .frame(minWidth: 60, minHeight: 44)
                .contentShape(Rectangle())
                .accessibilityIdentifier("undo")
            }
        }
        .padding(.leading, 16)
        .padding(.trailing, toast.undo == nil ? 16 : 8)
        .padding(.vertical, toast.undo == nil ? 12 : 4)
        .card()
    }

    private var problems: some View {
        HStack(alignment: .top, spacing: 8) {
            VStack(alignment: .leading, spacing: 6) {
                // The latest few in full; the rows themselves are back where
                // they were, so the count is enough for the rest.
                ForEach(notices.problems.suffix(3)) { problem in
                    Label {
                        Text(problem.text).font(.subheadline).fixedSize(horizontal: false, vertical: true)
                    } icon: {
                        Image(systemName: "exclamationmark.triangle.fill").foregroundStyle(Theme.danger)
                    }
                }
                if notices.problems.count > 3 {
                    Text("And \(notices.problems.count - 3) more not saved.").font(.subheadline.bold())
                }
            }
            .frame(maxWidth: .infinity, alignment: .leading)
            .padding(.vertical, 10)
            Button { notices.dismissProblems() } label: {
                Image(systemName: "xmark").frame(width: 44, height: 44).contentShape(Rectangle())
            }
            .accessibilityLabel("Dismiss")
        }
        .padding(.leading, 16)
        .card()
        .accessibilityIdentifier("problems")
    }
}

extension View {
    /// The unit's name in large type, except at the accessibility sizes: cut to
    /// "Demo Com…" it no longer says which unit is on screen.
    func unitTitle(_ name: String) -> some View { modifier(UnitTitle(name: name)) }

    /// Every screen carries the bar itself: around the navigation stack it would
    /// sit on top of the search field.
    func noticeBar(_ notices: Notices) -> some View {
        safeAreaInset(edge: .bottom, spacing: 0) { NoticeBar(notices: notices) }
    }
}

private struct UnitTitle: ViewModifier {
    let name: String
    @Environment(\.dynamicTypeSize) private var typeSize

    func body(content: Content) -> some View {
        content.navigationTitle(name).navigationBarTitleDisplayMode(typeSize.isAccessibilitySize ? .inline : .automatic)
    }
}

private extension View {
    func card() -> some View {
        background(Color(uiColor: .secondarySystemGroupedBackground), in: RoundedRectangle(cornerRadius: 12))
            .overlay(RoundedRectangle(cornerRadius: 12).strokeBorder(Color(uiColor: .separator)))
            .shadow(color: .black.opacity(0.12), radius: 6, y: 2)
    }
}

/// A refresh that failed, above content that is still there: what, how old, and
/// the way to try again.
struct StaleSection: View {
    let message: String
    let since: Date?
    let retry: () async -> Void

    var body: some View {
        Section {
            VStack(alignment: .leading, spacing: 4) {
                Label(message, systemImage: "wifi.exclamationmark").foregroundStyle(Theme.warning)
                if let since {
                    Text("Showing what was loaded at \(since.formatted(date: .omitted, time: .shortened)). It may have changed since.")
                        .font(.subheadline).foregroundStyle(.secondary)
                }
            }
            Button("Try again") { Task { await retry() } }
        }
    }
}
