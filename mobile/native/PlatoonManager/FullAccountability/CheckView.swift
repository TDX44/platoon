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
    /// The unit's list and what to do with one started from here, when this is
    /// the way in to full accountability and not a check picked from a list.
    var checks: ChecksModel?
    var started: ((Int) -> Void)?
    /// Closed here, by this leader. Nil: stay and show the report.
    var closed: ((Int) -> Void)?
    /// Deleted here. Nil: go back.
    var deleted: (() -> Void)?

    @State private var filter: CheckFilter = .toDo
    @State private var search = ""
    @State private var marking: CheckEntry?
    @State private var problem: Problem?
    @State private var confirmsClose = false
    @State private var confirmsDelete = false
    /// Those the bulk mark is asking about.
    @State private var askedFormation: [Int]?
    @State private var showsReport = false
    @State private var quickMark: QuickMarkModel?
    @State private var asksToStart = false

    init(session: SessionModel, checkId: Int, unitId: Int, open: @escaping (Route) -> Void,
         checks: ChecksModel? = nil, started: ((Int) -> Void)? = nil,
         closed: ((Int) -> Void)? = nil, deleted: (() -> Void)? = nil) {
        _model = State(initialValue: CheckModel(session: session, checkId: checkId))
        self.unitId = unitId
        self.open = open
        self.checks = checks
        self.started = started
        self.closed = closed
        self.deleted = deleted
    }

    /// Closing, deleting or the formation mark went wrong. An alert: what it is
    /// about may be scrolled off, and it must not be missed.
    private struct Problem {
        let title: String
        let message: String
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
                CheckMarkSheet(entry: model.entry(entry.personId) ?? entry) { seen, result, method, note in
                    await model.mark(entry.personId, result, method: method, note: note, seen: seen, telling: false)
                }
            }
            .sheet(item: Binding(get: { quickMark }, set: { if $0 == nil { quickMark?.close() }; quickMark = $0 })) { QuickMarkView(model: $0) }
            .modifier(OwnCheckStarter(asks: $asksToStart, checks: checks, unitName: unitName, started: { started?($0) }) { problem = $0.map {
                Problem(title: "No check was started", message: $0)
            } })
            .sheet(isPresented: $showsReport) { CheckReportSheet(check: model.check, report: model.detail.value?.report ?? "") }
            .alert(closeQuestion, isPresented: $confirmsClose) {
                Button("Close & report") { close() }
                Button("Keep it open", role: .cancel) {}
            } message: {
                Text(closeMessage)
            }
            .alert("Delete this check?", isPresented: $confirmsDelete) {
                Button("Delete check", role: .destructive) { delete() }
                Button("Keep", role: .cancel) {}
            } message: {
                Text("Every mark on it goes too, with no report. This can't be undone.")
            }
            .alert("Mark \(askedFormation?.count ?? 0) accounted for?",
                   isPresented: Binding(get: { askedFormation != nil }, set: { if !$0 { askedFormation = nil } }),
                   presenting: askedFormation) { asked in
                Button("Mark \(asked.count)") { markFormation(asked) }
                Button("Cancel", role: .cancel) {}
            } message: { _ in
                Text("Everyone still pending here who is marked present on today\u{2019}s roster. They are recorded as seen at formation. Anyone not marked today still has to be reached.")
            }
            .alert(problem?.title ?? "", isPresented: Binding(get: { problem != nil }, set: { if !$0 { problem = nil } }), presenting: problem) { _ in
                Button("OK", role: .cancel) {}
            } message: { Text($0.message) }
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
            if model.isOpen, model.check?.canClose == true {
                Button(action: askClose) { Label("Close & report", systemImage: "checkmark.seal") }
                    .disabled(model.busy)
                    .accessibilityIdentifier("check-menu-close")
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
        let formation = checkFormationPeople(d.entries)
        return List {
            if let error = model.detail.error {
                StaleSection(message: error, since: model.detail.loadedAt) { await model.reload() }
            }
            Section {
                CheckProgress(check: d.check, loadedAt: model.detail.loadedAt, isLoading: model.detail.isLoading)
                if d.partial {
                    Label("You see the \(d.entries.count) people in your unit. The numbers are the whole check's.",
                          systemImage: "info.circle")
                        .font(.subheadline).foregroundStyle(.secondary)
                        .accessibilityIdentifier("check-partial")
                }
                alsoOpen(d)
                if session.offersQuickAdd, !d.check.counts.isComplete {
                    Button { quickMark = QuickMarkModel(check: model) } label: {
                        Label("Mark from a photo or list", systemImage: "text.viewfinder").frame(minHeight: 28)
                    }
                    .disabled(model.busy)
                    .accessibilityIdentifier("check-quick-mark")
                }
                if !formation.isEmpty {
                    Button { askedFormation = formation } label: {
                        Label("Mark accounted: \(formation.count) present today", systemImage: "checkmark.circle").frame(minHeight: 28)
                    }
                    .disabled(model.busy)
                    .accessibilityIdentifier("check-formation")
                }
                // With somebody left it waits below them: closing can't be undone.
                if d.check.canClose, d.check.counts.isComplete {
                    closeButton.buttonStyle(PrimaryButtonStyle()).padding(.vertical, 4)
                }
            }
            Section {
                FilterChips(selection: $filter, entries: d.entries)
                    .listRowInsets(EdgeInsets(top: 0, leading: 0, bottom: 0, trailing: 0))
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
            if d.check.canClose, !d.check.counts.isComplete, term.isEmpty {
                Section {
                    closeButton.buttonStyle(SecondaryButtonStyle())
                } footer: {
                    Text("Ends the check for every leader and makes the report.")
                }
                .listRowBackground(Color.clear)
                .listRowInsets(EdgeInsets())
            }
        }
        .listStyle(.insetGrouped)
        // A small phone has to show somebody to mark without scrolling.
        .listSectionSpacing(.compact)
        .contentMargins(.top, 8, for: .scrollContent)
        .animation(reduceMotion ? nil : .default, value: shown)
        .searchable(text: $search, prompt: "Name, unit or note")
        .autocorrectionDisabled()
    }

    private var unitName: String { session.unitTree.unitById(unitId)?.name ?? "this unit" }

    /// The other checks a mark here counts on, and the unit's own one: the way to
    /// it, or to start it when this is one from above.
    @ViewBuilder
    private func alsoOpen(_ d: CheckDetail) -> some View {
        let own = d.check.unitId == unitId ? nil : d.alsoOpen.first { $0.unitId == unitId }
        if let text = checkAlsoOpenText(d.alsoOpen) {
            Label(text, systemImage: "link")
                .font(.subheadline).foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)
                .accessibilityIdentifier("check-also-open")
        }
        if let own {
            NavigationLink(value: Route.check(id: own.id, unitId: unitId)) {
                Label("Open the \(unitName) check", systemImage: "checklist").foregroundStyle(Color.accentColor).frame(minHeight: 28)
            }
            .accessibilityIdentifier("check-own")
        } else if let checks, checks.own == nil, checks.current?.id == d.check.id, d.check.unitId != unitId {
            Button { asksToStart = true } label: {
                Label(checks.starting ? "Starting…" : "Start a separate check for \(unitName)", systemImage: "plus.circle").frame(minHeight: 28)
            }
            .disabled(checks.starting)
            .accessibilityIdentifier("check-start-own")
        }
    }

    private var closeButton: some View {
        Button(model.busy ? "Working…" : "Close & report", action: askClose)
            .disabled(model.busy)
            .accessibilityIdentifier("check-close")
    }

    private func askClose() {
        if model.check?.counts.isComplete == true { close() } else { confirmsClose = true }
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
        // Said of the caller's own people, whatever is left on the rest of it.
        case .toDo: return "Everyone on your list is accounted for."
        case .help: return "Nobody needs help."
        case .accounted: return "Nobody marked accounted yet."
        case .all: return "No one on this check."
        }
    }

    private var closeQuestion: String {
        guard let left = model.check?.counts.toDo, left > 0 else { return "Close this check?" }
        return "Close with \(left) not accounted for?"
    }

    private var closeMessage: String {
        var parts: [String] = []
        if let c = model.check?.counts {
            if c.unreached > 0 { parts.append("\(c.unreached) not reached") }
            if c.pending > 0 { parts.append("\(c.pending) pending") }
        }
        return (parts.isEmpty ? "" : parts.joined(separator: " and ") + ". The report lists them that way. ")
            + "A closed check can't be reopened, and nobody can mark anyone on it."
    }

    // MARK: - Closed

    private func closedView(_ d: CheckDetail) -> some View {
        ScrollView {
            VStack(alignment: .leading, spacing: 16) {
                if let error = model.detail.error {
                    Label(error, systemImage: "wifi.exclamationmark").font(.subheadline).foregroundStyle(Theme.warning)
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

    /// The model says how it went.
    private func mark(_ e: CheckEntry, _ result: String) {
        Task { await model.mark(e.personId, result, seen: e) }
    }

    private func markFormation(_ asked: [Int]) {
        Task {
            switch await model.markFormation(asked) {
            case .saved, .sessionEnded: break
            case .changed(let message): problem = Problem(title: "Not everyone was marked", message: message)
            case .failed(let message): problem = Problem(title: "Not everyone was marked", message: message)
            case .unknown(let message): problem = Problem(title: "Not sure who was marked", message: message)
            }
        }
    }

    private func close() {
        Task {
            switch await model.close() {
            case .saved: closed?(model.checkId)
            case .sessionEnded: break
            case .failed(let message), .changed(let message): problem = Problem(title: "The check was not closed", message: message)
            case .unknown(let message): problem = Problem(title: "Not sure whether the check is closed", message: message)
            }
        }
    }

    private func delete() {
        Task {
            switch await model.delete() {
            case .saved: if let deleted { deleted() } else { dismiss() }
            case .sessionEnded: break
            case .failed(let message), .changed(let message): problem = Problem(title: "The check was not deleted", message: message)
            case .unknown(let message): problem = Problem(title: "Not sure whether the check is deleted", message: message)
            }
        }
    }
}

/// Starting the unit's own check from one above it. Only with the unit's list.
private struct OwnCheckStarter: ViewModifier {
    @Binding var asks: Bool
    let checks: ChecksModel?
    let unitName: String
    let started: (Int) -> Void
    let problem: (String?) -> Void

    func body(content: Content) -> some View {
        if let checks {
            content.startsCheck($asks, model: checks, unitName: unitName, started: started, problem: problem)
        } else {
            content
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
                    if c.pending > 0 { Badge("\(c.pending) pending", style: "other") }
                    if c.unreached > 0 { Badge("\(c.unreached) not reached", style: "unaccounted") }
                }
                if c.help > 0 { Badge("\(c.help) need\(c.help == 1 ? "s" : "") help", style: "help") }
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

/// To do, Needs help, Accounted, All, each with how many. On a second line when
/// there is no room for one: a filter that is cut off is one nobody finds.
private struct FilterChips: View {
    @Binding var selection: CheckFilter
    let entries: [CheckEntry]
    @Environment(\.dynamicTypeSize) private var typeSize

    var body: some View {
        WrapLayout(spacing: 8, lineSpacing: typeSize.isAccessibilitySize ? 8 : 0) {
            ForEach(CheckFilter.allCases, id: \.self) { f in
                let on = selection == f
                Button { selection = f } label: {
                    HStack(spacing: 6) {
                        Text(f.label)
                        Text("\(f.count(entries))").monospacedDigit().foregroundStyle(on ? Theme.onAccent : .secondary)
                    }
                    .font(.subheadline.weight(.semibold))
                    .lineLimit(1)
                    .padding(.horizontal, 12)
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
        .frame(maxWidth: .infinity, alignment: .leading)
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
                TickButton { mark("accounted") }
                    .accessibilityLabel("Mark \(personLabel(entry)) accounted for")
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
