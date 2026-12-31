import PlatoonCore
import SwiftUI

/// The accountability roster of one unit and everything below it.
struct RosterView: View {
    @Environment(SessionModel.self) private var session
    @Environment(\.accessibilityReduceMotion) private var reduceMotion
    let store: RosterStore
    let open: (Route) -> Void
    let start: (RosterTask) -> Void

    @State private var actions = SoldierActionState()
    @State private var search = ""
    @State private var collapsed: Set<SectionKey> = []
    @State private var showsAllPresent = false
    /// Whether a full accountability check covers this unit.
    @State private var checks: ChecksModel?

    private enum SectionKey: String { case present, away, ftr, scheduled }

    /// `DASH_PRESENT_LIMIT`: a company's worth of present soldiers must not
    /// bury who is away.
    private static let presentLimit = 8
    /// "Show all 9" under eight of them is a tap to see one name.
    private static func hides(_ count: Int) -> Bool { count > presentLimit + 2 }

    private var term: String { search.trimmingCharacters(in: .whitespaces) }

    var body: some View {
        let everyone = store.people
        let all = rosterSections(everyone, today: store.today)
        let shown = term.isEmpty ? all : rosterSections(everyone.filter { matchesRosterSearch($0, term) }, today: store.today)
        List {
            if store.loadedAt != nil {
                if let error = store.loadError {
                    StaleSection(message: error, since: store.loadedAt) { await store.refresh() }
                }
                if let check = checks?.current {
                    Section { CheckBanner(check: check, unitId: store.unitId) { open(.fullAccountability(unitId: store.unitId)) } }
                }
                if !everyone.isEmpty {
                    if term.isEmpty { summary(everyone.count, unaccounted: all.unaccounted.count) }
                    sections(shown, of: all)
                }
            }
        }
        .listStyle(.insetGrouped)
        .animation(reduceMotion ? nil : .default, value: shown)
        .noticeBar(session.notices)
        .overlay { placeholder(isEmpty: everyone.isEmpty) }
        .unitTitle(session.unitTree.unitById(store.unitId)?.name ?? "Roster")
        .searchable(text: $search, prompt: "Name or rank")
        .autocorrectionDisabled()
        .refreshable { await store.refresh() }
        .soldierActions(actions, store: store)
        .toolbar {
            ToolbarItem(placement: .topBarTrailing) {
                UnitMenu(unitId: store.unitId, onRoster: true, hasPeople: !everyone.isEmpty, open: open, start: start)
            }
        }
        .task {
            if store.needsRefresh { await store.refresh() }
        }
        // Looked at again whenever the roster is.
        .task(id: store.loadedAt) {
            if checks == nil { checks = ChecksModel(session: session, unitId: store.unitId) }
            await checks?.reload()
        }
    }

    // MARK: - Sections

    private func summary(_ total: Int, unaccounted: Int) -> some View {
        Section {
            VStack(alignment: .leading, spacing: 8) {
                Text("\(Text("\(total - unaccounted)").font(.title2.bold())) of \(total) accounted")
                    .monospacedDigit()
                AccountedBar(percent: (total - unaccounted) * 100 / max(total, 1), done: unaccounted == 0)
                if let loadedAt = store.loadedAt {
                    Text(store.isRefreshing ? "Updating…" : "Updated \(loadedAt.formatted(date: .omitted, time: .shortened))")
                        .font(.caption).foregroundStyle(.secondary)
                }
            }
            .padding(.vertical, 4)
            .accessibilityElement(children: .combine)
            ButtonRow {
                // Whichever comes next is the primary one.
                formationButton(isNext: unaccounted > 0)
                reportButton(isNext: unaccounted == 0)
            }
            .padding(.vertical, 4)
        }
    }

    @ViewBuilder
    private func formationButton(isNext: Bool) -> some View {
        let button = Button { start(.formation(unitId: store.unitId)) } label: {
            Text("Formation mode").lineLimit(1).minimumScaleFactor(0.7)
        }
        .accessibilityIdentifier("roster-formation")
        if isNext { button.buttonStyle(PrimaryButtonStyle()) } else { button.buttonStyle(SecondaryButtonStyle()) }
    }

    @ViewBuilder
    private func reportButton(isNext: Bool) -> some View {
        let button = Button("Report") { start(.report(unitId: store.unitId)) }.accessibilityIdentifier("roster-report")
        if isNext { button.buttonStyle(PrimaryButtonStyle()) } else { button.buttonStyle(SecondaryButtonStyle()) }
    }

    @ViewBuilder
    private func sections(_ shown: RosterSections, of all: RosterSections) -> some View {
        // Always first, always there: an empty one is the good news.
        Section {
            ForEach(shown.unaccounted) { row($0, .unaccounted) }
            if shown.unaccounted.isEmpty {
                if term.isEmpty {
                    Label("Everyone accounted for", systemImage: "checkmark.circle.fill")
                        .foregroundStyle(Theme.done)
                } else {
                    Text("No one unaccounted matches \u{201C}\(term)\u{201D}.").foregroundStyle(.secondary)
                }
            }
        } header: {
            header("Unaccounted", count(shown.unaccounted, all.unaccounted), color: all.unaccounted.isEmpty ? nil : Theme.danger)
        }

        if !shown.present.isEmpty {
            let limited = term.isEmpty && !showsAllPresent && Self.hides(shown.present.count)
            Section {
                if isOpen(.present) {
                    ForEach(limited ? Array(shown.present.prefix(Self.presentLimit)) : shown.present) { row($0, .present) }
                    if term.isEmpty && Self.hides(shown.present.count) {
                        Button(limited ? "Show all \(shown.present.count)" : "Show fewer") { showsAllPresent.toggle() }
                    }
                }
            } header: {
                toggle(.present, "Present for Duty", count(shown.present, all.present))
            }
        }
        group(.away, "Away but Accounted For", shown.away, all.away, .away)
        group(.ftr, "FTR: Failure to Report", shown.ftr, all.ftr, .away)
        group(.scheduled, "Scheduled", shown.scheduled, all.scheduled, .scheduled)
    }

    @ViewBuilder
    private func group(_ key: SectionKey, _ title: String, _ people: [Person], _ all: [Person], _ kind: PersonRow.Kind) -> some View {
        if !people.isEmpty {
            Section {
                if isOpen(key) {
                    // A soldier can be both away and scheduled: the ids say which row.
                    ForEach(people.map { Entry(key: key.rawValue, person: $0) }) { row($0.person, kind) }
                }
            } header: {
                toggle(key, title, count(people, all))
            }
        }
    }

    private struct Entry: Identifiable {
        let key: String
        let person: Person
        var id: String { "\(key)-\(person.id)" }
    }

    private func isOpen(_ key: SectionKey) -> Bool { !term.isEmpty || !collapsed.contains(key) }

    private func count(_ shown: [Person], _ all: [Person]) -> String {
        term.isEmpty || shown.count == all.count ? "\(all.count)" : "\(shown.count) of \(all.count)"
    }

    private func header(_ title: String, _ count: String, color: Color? = nil) -> some View {
        HStack(spacing: 8) {
            Text(title).font(.headline).foregroundStyle(color ?? .primary)
            Text(count).font(.headline).monospacedDigit().foregroundStyle(color ?? .secondary)
            Spacer(minLength: 0)
        }
        .textCase(nil)
        .accessibilityElement(children: .combine)
        .accessibilityAddTraits(.isHeader)
    }

    private func toggle(_ key: SectionKey, _ title: String, _ count: String) -> some View {
        Button {
            if collapsed.remove(key) == nil { collapsed.insert(key) }
        } label: {
            HStack {
                header(title, count)
                if term.isEmpty {
                    Image(systemName: "chevron.down")
                        .font(.footnote.weight(.semibold))
                        .foregroundStyle(.secondary)
                        .rotationEffect(.degrees(isOpen(key) ? 0 : -90))
                }
            }
            .frame(minHeight: 44)
            .contentShape(Rectangle())
        }
        .buttonStyle(.plain)
        .disabled(!term.isEmpty)
        .accessibilityValue(isOpen(key) ? "Expanded" : "Collapsed")
    }

    private func row(_ p: Person, _ kind: PersonRow.Kind) -> some View {
        PersonRow(person: p, kind: kind, unitName: session.subUnit(p.unitId, on: store.unitId), store: store, actions: actions) {
            open(.soldier(id: p.id, unitId: store.unitId))
        }
    }

    // MARK: - Nothing to show

    @ViewBuilder
    private func placeholder(isEmpty: Bool) -> some View {
        if store.loadedAt == nil {
            if let error = store.loadError {
                ContentUnavailableView {
                    Label("Can't load this roster", systemImage: "wifi.exclamationmark")
                } description: {
                    Text(error)
                } actions: {
                    Button("Try again") { Task { await store.refresh() } }.buttonStyle(.bordered).controlSize(.large)
                }
                .disabled(store.isRefreshing)
            } else {
                ProgressView("Loading roster…").controlSize(.large)
            }
        } else if isEmpty && store.loadError == nil {
            // Not "all accounted for": there is nobody to account for.
            ContentUnavailableView("No one on this roster yet", systemImage: "person.3",
                                   description: Text("Add people at app.platoonmanager.com on a computer."))
        }
    }
}
