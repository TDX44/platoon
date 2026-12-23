import PlatoonCore
import SwiftUI

/// One soldier: who they are, today's status with the roster's own actions,
/// and every absence on record.
struct SoldierView: View {
    @Environment(SessionModel.self) private var session
    let store: RosterStore
    let personId: Int

    @State private var actions = SoldierActionState()
    @State private var profile = Live<SoldierProfile>()
    @State private var editing = false
    @State private var history: [Absence]?
    @State private var historyError: String?
    @State private var cancelling: Absence?
    @State private var cancelError: String?

    var body: some View {
        Group {
            if let person = store.person(personId) {
                list(person)
            } else if store.loadedAt == nil {
                // Opened from the directory or a duty, before the roster.
                LoadingOrFailed(loading: "Loading…", failed: "Can't load this soldier",
                                error: store.loadError, isLoading: store.isRefreshing) { await store.refresh() }
            } else {
                ContentUnavailableView("No longer on this roster", systemImage: "person.slash",
                                       description: Text("They may have moved to another unit."))
            }
        }
        .noticeBar(session.notices)
        .navigationBarTitleDisplayMode(.inline)
        .soldierActions(actions, store: store)
        // Any refresh or saved change is a reason to look at the absences again.
        .task(id: store.generation) { if store.loadedAt != nil { await load() } }
        .task { if store.needsRefresh { await store.refresh() } }
        .task { if profile.isBehind(session) { await loadProfile() } }
        .onChange(of: session.wakes) { Task { await loadProfile() } }
        .sheet(isPresented: $editing) {
            ProfileEditView(store: store, personId: personId) { profile.set($0) }
        }
    }

    private func list(_ p: Person) -> some View {
        List {
            Section { SoldierHeader(person: p, unitName: session.unitTree.unitById(p.unitId)?.name, today: store.today,
                                    saving: store.saving.contains(p.id)) }
            Section {
                SoldierActionButtons(person: p, store: store, state: actions)
                // Away: a separate, later absence is still one to book.
                if p.status != "present" {
                    Button { actions.form = .new(p) } label: { Label("Add another absence…", systemImage: "calendar.badge.plus") }
                        .disabled(store.saving.contains(p.id))
                }
            }
            if let cancelError {
                Section { Label(cancelError, systemImage: "exclamationmark.triangle.fill").foregroundStyle(Theme.danger) }
            }
            absences(p)
            ProfileSections(profile: profile, edit: { editing = true }) { await loadProfile() }
            if let history { section("Past absences", history.filter { $0.state == "completed" }, nil) }
        }
        .toolbar {
            ToolbarItem(placement: .primaryAction) {
                Button("Edit") { editing = true }.accessibilityLabel("Edit profile").accessibilityIdentifier("edit-profile")
            }
        }
        .listStyle(.insetGrouped)
        .navigationTitle(personLabel(p))
        .refreshable {
            async let roster = store.refresh()
            async let profile: Void = loadProfile()
            _ = await (roster, profile)
        }
        .alert(cancelling.map { "Cancel \(personLabel(p))'s \(absenceNoun($0.status))?" } ?? "",
               isPresented: Binding(get: { cancelling != nil }, set: { if !$0 { cancelling = nil } }),
               presenting: cancelling) { absence in
            Button("Cancel \(absenceNoun(absence.status))", role: .destructive) { cancel(absence) }
            Button("Keep it", role: .cancel) {}
        } message: { Text(question($0)) }
    }

    @ViewBuilder
    private func absences(_ p: Person) -> some View {
        if let historyError {
            Section("Absences") {
                Label(historyError, systemImage: "wifi.exclamationmark").foregroundStyle(Theme.warning)
                Button("Try again") { Task { await load() } }
            }
        }
        if let history {
            if !history.contains(where: { $0.state != "completed" }) {
                Section("Absences") { Text(history.isEmpty ? "No absences on record." : "None now, none scheduled.").foregroundStyle(.secondary) }
            }
            section("Current", history.filter { $0.state == "active" }, p)
            section("Scheduled", history.filter { $0.state == "scheduled" }.reversed(), p)
        } else if historyError == nil {
            Section("Absences") {
                HStack(spacing: 8) { ProgressView(); Text("Loading…").foregroundStyle(.secondary) }
            }
        }
    }

    /// `editable` is nil for history, which nothing may change.
    @ViewBuilder
    private func section(_ title: String, _ rows: [Absence], _ editable: Person?) -> some View {
        if !rows.isEmpty {
            Section("\(title) (\(rows.count))") {
                ForEach(rows) { absence in
                    AbsenceRow(absence: absence, today: store.today,
                               edit: editable.map { p in { actions.form = .row(p, absence) } },
                               cancel: editable.map { _ in { cancelling = absence } })
                        .disabled(store.saving.contains(personId))
                }
            }
        }
    }

    private func question(_ a: Absence) -> String {
        var lines = [[absenceTitle(a), a.notes].filter { !$0.isEmpty }.joined(separator: ", ") + "."]
        if a.state == "active" {
            lines.append("It is running now. Cancelling removes it from their record and puts them back on the roster, to be accounted for today.")
        }
        if a.seriesId != nil {
            lines.append("This is one of a repeating series. Only this one is cancelled; the others stay.")
        }
        return lines.joined(separator: "\n\n")
    }

    private func cancel(_ absence: Absence) {
        cancelError = nil
        Task {
            switch await store.cancel(absence, for: personId) {
            case .failed(let message): cancelError = "\(absenceTitle(absence)) was not cancelled. \(message)"
            case .unknown(let message): cancelError = message
            case .saved, .wouldEnd, .sessionEnded: break
            }
        }
    }

    private func loadProfile() async {
        await profile.load(session) { try await session.api.get("/api/personnel/\(personId)/profile") }
    }

    private func load() async {
        do {
            history = try await store.absences(of: personId)
            historyError = nil
        } catch {
            if let message = await session.absorb(error) { historyError = message }
        }
    }
}

private struct SoldierHeader: View {
    let person: Person
    let unitName: String?
    let today: String
    let saving: Bool

    var body: some View {
        let d = awayDetail(person, today: today)
        VStack(alignment: .leading, spacing: 8) {
            Text(fullLabel(person)).font(.title2.bold())
            if let unitName { Text(unitName).foregroundStyle(.secondary) }
            FlowRow {
                if isUnaccounted(person, today: today) {
                    Badge("Unaccounted", style: "unaccounted")
                } else {
                    Badge(status: person.status)
                }
                if person.status != "present" && d.returningToday { Badge("Returning today", style: "scheduled") }
                if saving { ProgressView().accessibilityLabel("Saving") }
            }
            if person.status != "present" {
                let text = [d.notes, d.range].filter { !$0.isEmpty }.joined(separator: " · ")
                if !text.isEmpty {
                    Text(text).font(.subheadline).foregroundStyle(.secondary).fixedSize(horizontal: false, vertical: true)
                }
            }
            if person.noFormation {
                Text("Doesn't attend formation").font(.subheadline).foregroundStyle(.secondary)
            }
        }
        .padding(.vertical, 4)
        .accessibilityElement(children: .combine)
    }
}

/// One absence, with Edit and Cancel in a menu when it can still change.
private struct AbsenceRow: View {
    let absence: Absence
    let today: String
    let edit: (() -> Void)?
    let cancel: (() -> Void)?

    /// " 2025" on history from another year: "23OCT" alone would read as the last one.
    private var otherYear: String {
        guard absence.state == "completed", !absence.fromDate.isEmpty,
              absence.fromDate.prefix(4) != today.prefix(4) else { return "" }
        return " \(absence.fromDate.prefix(4))"
    }

    var body: some View {
        HStack(alignment: .top, spacing: 8) {
            VStack(alignment: .leading, spacing: 4) {
                FlowRow {
                    Badge(status: absence.status)
                    let range = absenceRange(from: absence.fromDate, to: absence.toDate)
                    if !range.isEmpty { Text(range + otherYear).font(.subheadline.weight(.medium)) }
                }
                let text = [absence.notes, absence.location].filter { !$0.isEmpty }.joined(separator: " · ")
                if !text.isEmpty {
                    Text(text).font(.subheadline).foregroundStyle(.secondary).fixedSize(horizontal: false, vertical: true)
                }
                if absence.seriesId != nil {
                    // Not a Label: a List lines the row's rule up with one.
                    HStack(spacing: 4) {
                        Image(systemName: "repeat").accessibilityHidden(true)
                        Text("Repeats")
                    }
                    .font(.caption).foregroundStyle(.secondary)
                }
            }
            .frame(maxWidth: .infinity, alignment: .leading)
            .accessibilityElement(children: .combine)
            if let edit, let cancel {
                Menu {
                    Button(action: edit) { Label("Edit…", systemImage: "pencil") }
                    Button(role: .destructive, action: cancel) { Label("Cancel absence…", systemImage: "trash") }
                } label: {
                    Image(systemName: "ellipsis")
                        .font(.body.weight(.semibold))
                        .foregroundStyle(Color.secondary)
                        .frame(minWidth: 44, minHeight: 44)
                        .contentShape(Rectangle())
                }
                .buttonStyle(.borderless)
                .accessibilityLabel("Edit or cancel \(absenceTitle(absence))")
                .accessibilityIdentifier("absence-\(absence.id)")
            }
        }
        .padding(.vertical, 2)
        .alignmentGuide(.listRowSeparatorLeading) { _ in 0 }
    }
}
