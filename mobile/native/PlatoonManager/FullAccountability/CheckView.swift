import PlatoonCore
import SwiftUI

/// One check. Open: everybody on it, by sub-unit, to mark. Closed: its numbers
/// and the server's report, read only.
struct CheckView: View {
    @Environment(SessionModel.self) private var session
    @Environment(\.scenePhase) private var scenePhase
    @Environment(\.dismiss) private var dismiss
    @Environment(\.accessibilityReduceMotion) private var reduceMotion
    @State private var model: CheckModel
    let unitId: Int
    let open: (Route) -> Void
    /// Closed here, by this leader. Nil: stay and show the report.
    var closed: ((Int) -> Void)?
    /// Deleted here. Nil: go back.
    var deleted: (() -> Void)?

    @State private var filter: CheckFilter = .toDo
    @State private var search = ""
    @State private var marking: CheckEntry?
    @State private var problem: String?
    @State private var confirmsClose = false
    @State private var confirmsDelete = false
    @State private var confirmsFormation = false
    @State private var showsReport = false

    init(session: SessionModel, checkId: Int, unitId: Int, open: @escaping (Route) -> Void,
         closed: ((Int) -> Void)? = nil, deleted: (() -> Void)? = nil) {
        _model = State(initialValue: CheckModel(session: session, checkId: checkId))
        self.unitId = unitId
        self.open = open
        self.closed = closed
        self.deleted = deleted
    }

    private var term: String { search.trimmingCharacters(in: .whitespaces) }

    var body: some View {
        content
            .navigationTitle(model.check?.name ?? "Full accountability")
            .navigationBarTitleDisplayMode(.inline)
            .noticeBar(session.notices)
            .keepsCurrent(session, isBehind: { model.detail.isBehind(session) }) { await model.reload() }
            .task(id: model.checkId) {
                // Other leaders are marking too.
                while !Task.isCancelled {
                    try? await Task.sleep(for: .seconds(20))
                    if !Task.isCancelled, scenePhase == .active, model.isOpen, model.saving.isEmpty, !model.busy {
                        await model.reload()
                    }
                }
            }
            .toolbar { ToolbarItem(placement: .topBarTrailing) { menu } }
            .sheet(item: $marking) { entry in
                CheckMarkSheet(entry: model.entry(entry.personId) ?? entry) { result, method, note in
                    mark(entry, result, method: method, note: note)
                }
            }
            .sheet(isPresented: $showsReport) { CheckReportSheet(check: model.check, report: model.detail.value?.report ?? "") }
            .confirmationDialog(closeQuestion, isPresented: $confirmsClose, titleVisibility: .visible) {
                Button("Close and report") { close() }
                Button("Keep it open", role: .cancel) {}
            } message: {
                Text("Once closed, nobody can mark anyone on it, and the report says who was not reached.")
            }
            .confirmationDialog("Delete this check?", isPresented: $confirmsDelete, titleVisibility: .visible) {
                Button("Delete check", role: .destructive) { delete() }
                Button("Keep", role: .cancel) {}
            } message: {
                Text("Every mark on it goes too. Use this for a check started by mistake.")
            }
            .confirmationDialog(formationQuestion, isPresented: $confirmsFormation, titleVisibility: .visible) {
                Button("Mark them accounted for") { markFormation() }
                Button("Cancel", role: .cancel) {}
            } message: {
                Text("Everyone marked present at today's formation who isn't checked yet, as Formation.")
            }
    }

    @ViewBuilder
    private var content: some View {
        if let d = model.detail.value {
            if d.check.open { openList(d) } else { closedView(d) }
        } else {
            LoadingOrFailed(loading: "Loading check…", failed: "Can't load this check",
                            error: model.detail.error, isLoading: model.detail.isLoading) { await model.reload() }
                .frame(maxWidth: .infinity, maxHeight: .infinity)
                .background(Color(uiColor: .systemGroupedBackground))
        }
    }

    private var menu: some View {
        Menu {
            if model.detail.value != nil {
                Button { showsReport = true } label: { Label("Report", systemImage: "doc.text") }
            }
            if model.isOpen {
                Button { open(.checkHistory(unitId: unitId)) } label: { Label("Past checks", systemImage: "clock.arrow.circlepath") }
            }
            if model.check?.canDelete == true {
                Button(role: .destructive) { confirmsDelete = true } label: { Label("Delete check", systemImage: "trash") }
            }
        } label: {
            Image(systemName: "ellipsis.circle")
        }
        .disabled(model.detail.value == nil)
        .accessibilityLabel("Check menu")
        .accessibilityIdentifier("check-menu")
    }

    // MARK: - Open

    private func openList(_ d: CheckDetail) -> some View {
        let shown = d.entries.filter { filter.includes($0) && matchesCheckSearch($0, term) }
        let groups = checkGroups(shown, order: session.unitTree.unitTreeOrder(rootOfTree))
        let formation = checkFormationMarks(d.entries).count
        return List {
            if let error = model.detail.error {
                StaleSection(message: error, since: model.detail.loadedAt) { await model.reload() }
            }
            if let problem {
                Section { Label(problem, systemImage: "exclamationmark.triangle.fill").foregroundStyle(Theme.danger) }
            }
            Section {
                CheckProgress(check: d.check, loadedAt: model.detail.loadedAt, isLoading: model.detail.isLoading)
                if d.partial {
                    Label("You see the \(d.entries.count) people in your unit. The numbers are the whole check's.",
                          systemImage: "info.circle")
                        .font(.subheadline).foregroundStyle(.secondary)
                        .accessibilityIdentifier("check-partial")
                }
                if formation > 0 {
                    Button("Mark \(formation) at today\u{2019}s formation") { confirmsFormation = true }
                        .buttonStyle(SecondaryButtonStyle())
                        .disabled(model.busy)
                        .accessibilityIdentifier("check-formation")
                        .padding(.vertical, 4)
                }
            }
            Section {
                FilterChips(selection: $filter, entries: d.entries)
                    .listRowInsets(EdgeInsets(top: 8, leading: 0, bottom: 8, trailing: 0))
                    .listRowBackground(Color.clear)
            }
            if groups.isEmpty {
                Section { Text(emptyText(d)).foregroundStyle(.secondary) }
            }
            ForEach(groups) { group in
                Section {
                    ForEach(group.entries) { e in
                        CheckRow(entry: e, saving: model.saving.contains(e.personId),
                                 mark: { result in mark(e, result) }, details: { marking = e })
                    }
                } header: {
                    HStack {
                        Text(group.unitName.isEmpty ? "Unit" : group.unitName)
                        Spacer()
                        Text("\(group.entries.count)").monospacedDigit()
                    }
                }
            }
        }
        .listStyle(.insetGrouped)
        .animation(reduceMotion ? nil : .default, value: shown)
        .searchable(text: $search, prompt: "Name, rank or unit")
        .autocorrectionDisabled()
        .safeAreaInset(edge: .bottom, spacing: 0) {
            if d.check.canClose {
                Button(model.busy ? "Working…" : "Close & report") {
                    if d.check.counts.toDo > 0 { confirmsClose = true } else { close() }
                }
                .buttonStyle(PrimaryButtonStyle())
                .disabled(model.busy)
                .accessibilityIdentifier("check-close")
                .padding(.horizontal, 16)
                .padding(.vertical, 12)
                .frame(maxWidth: .infinity)
                .background(.bar)
            }
        }
    }

    /// The top of the units this phone knows: the sub-units are in its tree.
    private var rootOfTree: Int {
        let tree = session.unitTree
        var id = unitId
        while let parent = tree.unitById(id)?.parentId, tree.unitById(parent) != nil { id = parent }
        return id
    }

    private func emptyText(_ d: CheckDetail) -> String {
        if !term.isEmpty { return "No one matches \u{201C}\(term)\u{201D}." }
        if d.entries.isEmpty { return "No one in your part of this check." }
        switch filter {
        case .toDo: return "Nobody left to check."
        case .help: return "Nobody needs assistance."
        case .accounted: return "Nobody accounted for yet."
        case .all: return "No one on this check."
        }
    }

    private var closeQuestion: String {
        guard let c = model.check?.counts else { return "Close this check?" }
        var parts: [String] = []
        if c.pending > 0 { parts.append("\(c.pending) not checked") }
        if c.unreached > 0 { parts.append("\(c.unreached) not reached") }
        return parts.isEmpty ? "Close this check?" : "Close with \(parts.joined(separator: " and "))?"
    }

    private var formationQuestion: String {
        let n = checkFormationMarks(model.entries).count
        return "Mark \(n) accounted for?"
    }

    // MARK: - Closed

    private func closedView(_ d: CheckDetail) -> some View {
        ScrollView {
            VStack(alignment: .leading, spacing: 16) {
                if let error = model.detail.error {
                    Label(error, systemImage: "wifi.exclamationmark").font(.subheadline).foregroundStyle(Theme.warning)
                }
                if let problem {
                    Label(problem, systemImage: "exclamationmark.triangle.fill").foregroundStyle(Theme.danger)
                }
                CheckProgress(check: d.check, loadedAt: nil, isLoading: false)
                    .padding(16)
                    .background(Color(uiColor: .secondarySystemGroupedBackground), in: RoundedRectangle(cornerRadius: 12))
                if d.report.isEmpty {
                    Text("The server sent no report for this check.").foregroundStyle(.secondary)
                } else {
                    ReportText(text: d.report)
                }
            }
            .padding(16)
        }
        .background(Color(uiColor: .systemGroupedBackground))
        .refreshable { await model.reload() }
        .safeAreaInset(edge: .bottom, spacing: 0) {
            if !d.report.isEmpty {
                ShareRow(text: d.report, copied: { UIPasteboard.general.string = d.report })
                    .padding(.horizontal, 16)
                    .padding(.vertical, 12)
                    .frame(maxWidth: .infinity)
                    .background(.bar)
            }
        }
    }

    // MARK: - Doing

    private func mark(_ e: CheckEntry, _ result: String, method: String = "", note: String? = nil) {
        problem = nil
        Task {
            if case .failed(let message) = await model.mark(e.personId, result, method: method, note: note) {
                problem = "\(personLabel(e)) was not marked. \(message)"
            }
        }
    }

    private func markFormation() {
        problem = nil
        Task {
            if case .failed(let message) = await model.markFormation() { problem = message }
        }
    }

    private func close() {
        problem = nil
        Task {
            switch await model.close() {
            case .saved: closed?(model.checkId)
            case .sessionEnded: break
            case .failed(let message): problem = "The check was not closed. \(message)"
            }
        }
    }

    private func delete() {
        problem = nil
        Task {
            switch await model.delete() {
            case .saved: if let deleted { deleted() } else { dismiss() }
            case .sessionEnded: break
            case .failed(let message): problem = "The check was not deleted. \(message)"
            }
        }
    }
}

/// How far a check has got: accounted for of all, and what is left.
private struct CheckProgress: View {
    let check: CheckSummary
    let loadedAt: Date?
    let isLoading: Bool

    var body: some View {
        let c = check.counts
        VStack(alignment: .leading, spacing: 8) {
            Text([check.unitName, startedLine].filter { !$0.isEmpty }.joined(separator: " · "))
                .font(.subheadline).foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)
            Text("\(Text("\(c.accountedFor)").font(.largeTitle.bold())) of \(c.total) accounted for")
                .font(.title3)
                .monospacedDigit()
            AccountedBar(percent: c.percent, done: c.isComplete)
            FlowRow {
                if c.isComplete {
                    Badge("Everyone accounted for", style: "present")
                } else {
                    if c.pending > 0 { Badge("\(c.pending) not checked", style: "other") }
                    if c.unreached > 0 { Badge("\(c.unreached) not reached", style: "unaccounted") }
                }
                if c.help > 0 { Badge("\(c.help) need\(c.help == 1 ? "s" : "") assistance", style: "help") }
            }
            if let loadedAt {
                Text(isLoading ? "Updating…" : "Updated \(loadedAt.formatted(date: .omitted, time: .shortened))")
                    .font(.caption).foregroundStyle(.secondary)
            }
        }
        .padding(.vertical, 4)
        .accessibilityElement(children: .combine)
        .accessibilityIdentifier("check-progress")
    }

    private var startedLine: String {
        if !check.open {
            return "Closed \(reportStamp(check.closedAt))" + (check.closedBy.isEmpty ? "" : " by \(check.closedBy)")
        }
        return "Started \(reportStamp(check.startedAt))" + (check.startedBy.isEmpty ? "" : " by \(check.startedBy)")
    }
}

/// To do, Needs help, Accounted, All, each with how many.
private struct FilterChips: View {
    @Binding var selection: CheckFilter
    let entries: [CheckEntry]

    var body: some View {
        ScrollView(.horizontal, showsIndicators: false) {
            HStack(spacing: 8) {
                ForEach(CheckFilter.allCases, id: \.self) { f in
                    let on = selection == f
                    Button { selection = f } label: {
                        HStack(spacing: 6) {
                            Text(f.label)
                            Text("\(f.count(entries))").monospacedDigit().foregroundStyle(on ? Theme.onAccent : .secondary)
                        }
                        .font(.subheadline.weight(.semibold))
                        .padding(.horizontal, 14)
                        .frame(minHeight: 36)
                        .foregroundStyle(on ? Theme.onAccent : Color.primary)
                        .background(on ? Color.accentColor : Color(uiColor: .tertiarySystemFill), in: Capsule())
                        .frame(minHeight: 44)
                        .contentShape(Rectangle())
                    }
                    .buttonStyle(.plain)
                    .accessibilityAddTraits(on ? .isSelected : [])
                    .accessibilityIdentifier("check-filter-\(f.rawValue)")
                }
            }
        }
        // Run to the screen's edge rather than stop short at the list's inset.
        .scrollClipDisabled()
    }
}

/// One soldier on an open check. The row opens every way to mark them; the
/// tick is Accounted in one tap.
private struct CheckRow: View {
    let entry: CheckEntry
    let saving: Bool
    let mark: (String) -> Void
    let details: () -> Void
    @Environment(\.dynamicTypeSize) private var typeSize

    var body: some View {
        let layout = typeSize.isAccessibilitySize
            ? AnyLayout(VStackLayout(alignment: .leading, spacing: 8))
            : AnyLayout(HStackLayout(alignment: .center, spacing: 4))
        layout {
            Button(action: details) {
                content
                    .frame(maxWidth: .infinity, minHeight: 44, alignment: .leading)
                    .contentShape(Rectangle())
            }
            .buttonStyle(.plain)
            .accessibilityHint("Shows every way to mark them")
            if saving {
                ProgressView().frame(width: 44, height: 44).accessibilityLabel("Saving")
            } else if !entry.isDone {
                Button { mark("accounted") } label: {
                    Image(systemName: "checkmark")
                        .font(.body.weight(.bold))
                        .foregroundStyle(Color.accentColor)
                        .padding(8)
                        .frame(minWidth: 44, minHeight: 44)
                        .background(Theme.accentSoft, in: Circle())
                        .contentShape(Rectangle())
                }
                .buttonStyle(.borderless)
                .accessibilityLabel("Mark \(personLabel(entry)) accounted for")
                .accessibilityRemoveTraits(.isSelected)
                .accessibilityIdentifier("check-tick-\(entry.personId)")
            }
        }
        .swipeActions(edge: .leading, allowsFullSwipe: true) {
            if !entry.isDone {
                Button { mark("accounted") } label: { Label("Accounted", systemImage: "checkmark") }
                    .tint(Color.accentColor)
            }
        }
        .swipeActions(edge: .trailing, allowsFullSwipe: false) {
            if entry.result != "unreached" {
                Button { mark("unreached") } label: { Label("Not reached", systemImage: "phone.down") }.tint(.red)
            }
            if entry.result != "help" {
                Button { mark("help") } label: { Label("Needs help", systemImage: "exclamationmark.triangle") }.tint(.orange)
            }
            Button(action: details) { Label("More", systemImage: "ellipsis") }.tint(.gray)
        }
        .disabled(saving)
    }

    private var content: some View {
        VStack(alignment: .leading, spacing: 4) {
            NameText(entry)
            DetailText([checkStatusContext(entry)])
            if entry.result != "pending" {
                FlowRow {
                    Badge(checkResultLabel(entry.result), style: style)
                    DetailText([checkMarkContext(entry)])
                }
            } else if !entry.note.isEmpty {
                DetailText([entry.note])
            }
        }
        .accessibilityElement(children: .combine)
        .accessibilityValue(checkResultLabel(entry.result))
    }

    private var style: String {
        switch entry.result {
        case "accounted": return "present"
        case "help": return "help"
        default: return "unaccounted"
        }
    }
}

/// The server's report, as it stands: to read, copy or share.
struct CheckReportSheet: View {
    @Environment(\.dismiss) private var dismiss
    let check: CheckSummary?
    let report: String

    var body: some View {
        NavigationStack {
            ScrollView {
                VStack(alignment: .leading, spacing: 12) {
                    if check?.open == true {
                        Label("In progress: this is how it stands now.", systemImage: "clock")
                            .font(.subheadline).foregroundStyle(.secondary)
                    }
                    if report.isEmpty {
                        Text("The server sent no report for this check.").foregroundStyle(.secondary)
                    } else {
                        ReportText(text: report)
                    }
                }
                .padding(16)
            }
            .background(Color(uiColor: .systemGroupedBackground))
            .navigationTitle("Report")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar { ToolbarItem(placement: .cancellationAction) { Button("Done") { dismiss() } } }
            .safeAreaInset(edge: .bottom, spacing: 0) {
                if !report.isEmpty {
                    ShareRow(text: report, copied: { UIPasteboard.general.string = report })
                        .padding(.horizontal, 16)
                        .padding(.vertical, 12)
                        .frame(maxWidth: .infinity)
                        .background(.bar)
                }
            }
        }
    }
}
