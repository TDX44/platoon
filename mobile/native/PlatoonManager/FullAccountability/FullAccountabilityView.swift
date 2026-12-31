import PlatoonCore
import SwiftUI

/// Full accountability for a unit: the open check it works on (its own, or the
/// nearest above), or the way to start one, those open on a part of it and the
/// checks closed before.
struct FullAccountabilityView: View {
    @Environment(SessionModel.self) private var session
    @Environment(\.scenePhase) private var scenePhase
    @State private var model: ChecksModel
    /// The check on screen. It stays there while it is open: another leader
    /// starting one for this unit must not take a half-typed note away.
    @State private var viewing: Int?
    let open: (Route) -> Void

    init(session: SessionModel, unitId: Int, open: @escaping (Route) -> Void) {
        _model = State(initialValue: ChecksModel(session: session, unitId: unitId))
        self.open = open
    }

    var body: some View {
        Group {
            if let list = model.list.value {
                if let current = list.open.first(where: { $0.id == viewing }) ?? model.current {
                    CheckView(session: session, checkId: current.id, unitId: model.unitId, open: open,
                              checks: model, started: { viewing = $0 },
                              closed: { id in
                                  // The report on top; behind it, the way to start the next one.
                                  open(.check(id: id, unitId: model.unitId))
                                  Task { await model.reload() }
                              },
                              deleted: { Task { await model.reload() } })
                        .id(current.id)
                        .onAppear { viewing = current.id }
                } else {
                    NoOpenCheckView(model: model, open: open)
                }
            } else {
                LoadingOrFailed(loading: "Loading…", failed: "Can't load full accountability",
                                error: model.list.error, isLoading: model.list.isLoading) { await model.reload() }
                    .frame(maxWidth: .infinity, maxHeight: .infinity)
                    .background(Color(uiColor: .systemGroupedBackground))
            }
        }
        .navigationTitle("Full accountability")
        .navigationBarTitleDisplayMode(.inline)
        .task { if model.list.isBehind(session) { await model.reload() } }
        .onChange(of: session.wakes) { Task { await model.reload() } }
        // Somebody else may start one: look again now and then while nothing is open.
        .task {
            while !Task.isCancelled {
                try? await Task.sleep(for: .seconds(20))
                if !Task.isCancelled, scenePhase == .active, model.current == nil { await model.reload() }
            }
        }
    }
}

/// Nothing open on the unit or above it: what a check is, Start, those open on a
/// part of the unit, and the ones before.
private struct NoOpenCheckView: View {
    @Environment(SessionModel.self) private var session
    let model: ChecksModel
    let open: (Route) -> Void
    @State private var asksToStart = false
    @State private var problem: String?

    var body: some View {
        let list = model.list.value ?? CheckList()
        List {
            if let error = model.list.error {
                StaleSection(message: error, since: model.list.loadedAt) { await model.reload() }
            }
            if !model.below.isEmpty {
                Section {
                    ForEach(model.below) { check in
                        NavigationLink(value: Route.check(id: check.id, unitId: model.unitId)) { CheckSummaryRow(check: check) }
                            .accessibilityIdentifier("check-open-\(check.id)")
                    }
                } header: {
                    Text("In progress")
                } footer: {
                    Text(model.below.count == 1 ? "It covers only a part of \(unitName)." : "Each covers only a part of \(unitName).")
                }
            }
            Section {
                VStack(alignment: .leading, spacing: 8) {
                    Text(model.below.isEmpty ? "Account for everyone" : "Start one for \(unitName)").font(.title2.bold())
                    Text(model.below.isEmpty ? "A full accountability check covers every soldier in \(unitName), wherever they are: on leave, on TDY or at home. Each leader reaches their own people and marks them. It never changes today's roster."
                         : "\(unitName) gets its own count and report. Everyone starts as pending, and new marks also count on the \(model.below.count > 1 ? "checks" : "check") already in progress.")
                        .font(.subheadline).foregroundStyle(.secondary)
                        .fixedSize(horizontal: false, vertical: true)
                }
                .padding(.vertical, 4)
                if let problem {
                    Label(problem, systemImage: "exclamationmark.triangle.fill").foregroundStyle(Theme.danger)
                }
                Button(model.starting ? "Starting…" : "Start full accountability") { asksToStart = true }
                    .buttonStyle(PrimaryButtonStyle())
                    .disabled(model.starting)
                    .accessibilityIdentifier("check-start")
                    .padding(.vertical, 4)
            }
            CheckHistorySection(history: list.history, unitId: model.unitId)
        }
        .listStyle(.insetGrouped)
        .noticeBar(session.notices)
        .refreshable { await model.reload() }
        .startsCheck($asksToStart, model: model, unitName: unitName, started: { _ in }, problem: { problem = $0 })
    }

    private var unitName: String { session.unitTree.unitById(model.unitId)?.name ?? "this unit" }
}

extension View {
    /// Asks for a title and starts a check on the model's unit. `problem` is told
    /// nil when it begins, and why when none was started.
    func startsCheck(_ asks: Binding<Bool>, model: ChecksModel, unitName: String, started: @escaping (Int) -> Void,
                     problem: @escaping (String?) -> Void) -> some View {
        modifier(StartsCheck(asks: asks, model: model, unitName: unitName, started: started, problem: problem))
    }
}

private struct StartsCheck: ViewModifier {
    @Binding var asks: Bool
    let model: ChecksModel
    let unitName: String
    let started: (Int) -> Void
    let problem: (String?) -> Void
    @State private var title = ""

    func body(content: Content) -> some View {
        content
            .onChange(of: asks) { _, on in if on { title = "" } }
            .alert("Start full accountability", isPresented: $asks) {
                TextField("Title (optional)", text: $title)
                    .accessibilityIdentifier("check-title")
                Button("Start", action: start)
                Button("Cancel", role: .cancel) {}
            } message: {
                Text("It begins with everyone in \(unitName) pending. A title says what it is for, such as \u{201C}Holiday block leave\u{201D} or \u{201C}Severe weather\u{201D}.")
            }
    }

    private func start() {
        problem(nil)
        Task {
            switch await model.start(title: title) {
            case .started(let check): started(check.id)
            case .sessionEnded: break
            case .alreadyOpen(let check):
                model.session.notices.confirm(check.map { "\($0.name) was already open for \($0.unitName). Here it is." }
                                              ?? "This unit already has a check open. Pull down to refresh.")
                if let check { started(check.id) }
            case .failed(let message): problem("The check was not started. \(message)")
            case .unknown(let message): problem(message)
            }
        }
    }
}

/// The checks closed before, newest first. Each opens its report.
struct CheckHistorySection: View {
    let history: [CheckSummary]
    let unitId: Int

    var body: some View {
        Section("Past checks") {
            if history.isEmpty {
                Text("None yet.").foregroundStyle(.secondary)
            }
            ForEach(history) { check in
                NavigationLink(value: Route.check(id: check.id, unitId: unitId)) { CheckSummaryRow(check: check) }
                    .accessibilityIdentifier("check-history-\(check.id)")
            }
        }
    }
}

struct CheckSummaryRow: View {
    let check: CheckSummary

    var body: some View {
        VStack(alignment: .leading, spacing: 4) {
            Text(check.name).font(.body.weight(.medium))
            DetailText([check.unitName, reportStamp(check.open ? check.startedAt : check.closedAt)])
            Text("\(check.counts.accountedFor) of \(check.counts.total) accounted for")
                .font(.subheadline.weight(.semibold))
                .monospacedDigit()
                .foregroundStyle(check.counts.isComplete ? Theme.done : Color.primary)
        }
        .padding(.vertical, 2)
        .accessibilityElement(children: .combine)
    }
}

/// On the roster and at home while a check covers the unit: how far it has got,
/// and the way back in.
struct CheckBanner: View {
    let check: CheckSummary
    /// The unit on screen: a check from above says whose numbers these are.
    let unitId: Int
    let action: () -> Void
    @Environment(\.dynamicTypeSize) private var typeSize

    var body: some View {
        let large = typeSize.isAccessibilitySize
        let layout = large ? AnyLayout(VStackLayout(alignment: .leading, spacing: 8)) : AnyLayout(HStackLayout(spacing: 12))
        Button(action: action) {
            layout {
                if !large {
                    Image(systemName: "checklist")
                        .font(.title3)
                        .foregroundStyle(Color.accentColor)
                        .accessibilityHidden(true)
                }
                VStack(alignment: .leading, spacing: 2) {
                    Text("Full accountability in progress").font(.subheadline.weight(.semibold))
                    Text([check.name, check.unitId == unitId ? "" : check.unitName, "\(check.counts.accountedFor) of \(check.counts.total) accounted for"]
                        .filter { !$0.isEmpty }.joined(separator: " · "))
                        .font(.subheadline).foregroundStyle(.secondary).monospacedDigit()
                        .fixedSize(horizontal: false, vertical: true)
                }
                .frame(maxWidth: .infinity, alignment: .leading)
                Text("Continue").font(.subheadline.weight(.semibold)).foregroundStyle(Color.accentColor)
            }
            .frame(minHeight: 44)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .listRowBackground(Theme.accentSoft)
        .accessibilityIdentifier("check-banner")
    }
}

/// The checks closed before, from an open one's menu.
struct CheckHistoryView: View {
    @Environment(SessionModel.self) private var session
    @State private var model: ChecksModel

    init(session: SessionModel, unitId: Int) {
        _model = State(initialValue: ChecksModel(session: session, unitId: unitId))
    }

    var body: some View {
        List {
            if let list = model.list.value {
                if let error = model.list.error {
                    StaleSection(message: error, since: model.list.loadedAt) { await model.reload() }
                }
                CheckHistorySection(history: list.history, unitId: model.unitId)
            }
        }
        .listStyle(.insetGrouped)
        .overlay {
            if model.list.value == nil {
                LoadingOrFailed(loading: "Loading…", failed: "Can't load past checks",
                                error: model.list.error, isLoading: model.list.isLoading) { await model.reload() }
            }
        }
        .navigationTitle("Past checks")
        .navigationBarTitleDisplayMode(.inline)
        .noticeBar(session.notices)
        .keepsCurrent(session, isBehind: { model.list.isBehind(session) }) { await model.reload() }
    }
}
