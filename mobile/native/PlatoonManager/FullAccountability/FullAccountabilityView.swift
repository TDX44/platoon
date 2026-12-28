import PlatoonCore
import SwiftUI

/// Full accountability for a unit: the open check that covers it, or the way to
/// start one and the checks closed before.
struct FullAccountabilityView: View {
    @Environment(SessionModel.self) private var session
    @Environment(\.scenePhase) private var scenePhase
    @State private var model: ChecksModel
    let open: (Route) -> Void

    init(session: SessionModel, unitId: Int, open: @escaping (Route) -> Void) {
        _model = State(initialValue: ChecksModel(session: session, unitId: unitId))
        self.open = open
    }

    var body: some View {
        Group {
            if let list = model.list.value {
                if list.open.count == 1, let current = list.current {
                    CheckView(session: session, checkId: current.id, unitId: model.unitId, open: open,
                              closed: { id in
                                  // The report on top; behind it, the way to start the next one.
                                  open(.check(id: id, unitId: model.unitId))
                                  Task { await model.reload() }
                              },
                              deleted: { Task { await model.reload() } })
                        .id(current.id)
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

/// Nothing open: what a check is, Start, and the ones before. With more than
/// one open below this unit, those instead.
private struct NoOpenCheckView: View {
    @Environment(SessionModel.self) private var session
    let model: ChecksModel
    let open: (Route) -> Void
    @State private var asksTitle = false
    @State private var title = ""
    @State private var problem: String?

    var body: some View {
        let list = model.list.value ?? CheckList()
        List {
            if let error = model.list.error {
                StaleSection(message: error, since: model.list.loadedAt) { await model.reload() }
            }
            if list.open.isEmpty {
                Section {
                    VStack(alignment: .leading, spacing: 8) {
                        Text("Account for everyone").font(.title2.bold())
                        Text("A full accountability check covers every soldier in \(unitName), wherever they are: on leave, on TDY or at home. Each leader reaches their own people and marks them. It never changes today's roster.")
                            .font(.subheadline).foregroundStyle(.secondary)
                            .fixedSize(horizontal: false, vertical: true)
                    }
                    .padding(.vertical, 4)
                    if let problem {
                        Label(problem, systemImage: "exclamationmark.triangle.fill").foregroundStyle(Theme.danger)
                    }
                    Button(model.starting ? "Starting…" : "Start full accountability") { title = ""; asksTitle = true }
                        .buttonStyle(PrimaryButtonStyle())
                        .disabled(model.starting)
                        .accessibilityIdentifier("check-start")
                        .padding(.vertical, 4)
                }
            } else {
                Section {
                    ForEach(list.open) { check in
                        NavigationLink(value: Route.check(id: check.id, unitId: model.unitId)) { CheckSummaryRow(check: check) }
                    }
                } header: {
                    Text("In progress")
                } footer: {
                    Text("A new check can't start here while these are open: one check at a time covers each soldier.")
                }
            }
            CheckHistorySection(history: list.history, unitId: model.unitId)
        }
        .listStyle(.insetGrouped)
        .noticeBar(session.notices)
        .refreshable { await model.reload() }
        .alert("Start full accountability", isPresented: $asksTitle) {
            TextField("Title (optional)", text: $title)
                .accessibilityIdentifier("check-title")
            Button("Start") { start() }
            Button("Cancel", role: .cancel) {}
        } message: {
            Text("For example \u{201C}Holiday block leave\u{201D} or \u{201C}Severe weather\u{201D}.")
        }
    }

    private var unitName: String { session.unitTree.unitById(model.unitId)?.name ?? "this unit" }

    private func start() {
        problem = nil
        Task {
            switch await model.start(title: title) {
            case .started, .sessionEnded: break
            case .alreadyOpen(let check):
                session.notices.confirm(check.map { "\($0.name) was already open for \($0.unitName). Here it is." }
                                        ?? "A check covering this unit was already open.")
            case .failed(let message): problem = "The check was not started. \(message)"
            case .unknown(let message): problem = message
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
                    Text("\(check.name) · \(check.counts.accountedFor) of \(check.counts.total) accounted for")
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
