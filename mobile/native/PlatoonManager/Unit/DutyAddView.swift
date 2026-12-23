import PlatoonCore
import SwiftUI

/// Puts one soldier on duty for the day on screen.
struct DutyAddView: View {
    @Environment(\.dismiss) private var dismiss
    @Environment(SessionModel.self) private var session
    let model: DutyModel

    /// The day the form was opened on. The roster under it may move on.
    @State private var day: String
    @State private var type = DUTY_TYPES[0]
    @State private var person: Person?
    @State private var notes = ""
    @State private var error: String?

    init(model: DutyModel) {
        self.model = model
        _day = State(initialValue: model.day)
    }

    var body: some View {
        NavigationStack {
            Form {
                Section(session.dutyDay.label(for: day)) {
                    ChoiceGrid(items: DUTY_TYPES, isSelected: { $0 == type }, choose: { type = $0; error = nil }) {
                        Text($0).font(.subheadline.weight(.medium)).multilineTextAlignment(.center)
                    }
                    .listRowInsets(EdgeInsets(top: 12, leading: 12, bottom: 12, trailing: 12))
                }
                Section {
                    NavigationLink {
                        SoldierPicker(store: model.store, title: "Who has duty?", groups: groups, note: note) { person = $0; error = nil }
                    } label: {
                        LabeledContent("Soldier", value: person.map(fullLabel) ?? "Choose")
                    }
                    .accessibilityIdentifier("duty-soldier")
                    if let person {
                        if let conflict = away[person.id] {
                            AwayWarning(text: "\(personLabel(person)) is \(conflict.label). You can still save this.")
                        }
                        if onDuty.contains(person.id) {
                            AwayWarning(text: "\(personLabel(person)) already has \(type) that day.")
                        }
                    }
                    if cantTell { CantTellWhoIsAway { await model.loadAway() } }
                    if isChecking, person != nil { DetailText(["Checking whether they are away that day…"]) }
                }
                Section {
                    TextField("Notes (optional)", text: Binding(get: { notes }, set: { notes = dutyNotesCut($0) }), axis: .vertical)
                        .accessibilityIdentifier("duty-notes")
                } footer: {
                    if notes.unicodeScalars.count > DUTY_NOTES_MAX_LEN - 40 {
                        Text("\(DUTY_NOTES_MAX_LEN - notes.unicodeScalars.count) characters left").monospacedDigit()
                    }
                }
            }
            .disabled(model.saving)
            .scrollDismissesKeyboard(.interactively)
            .navigationTitle("Add duty")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar { ToolbarItem(placement: .cancellationAction) { Button("Cancel") { dismiss() }.disabled(model.saving) } }
            .safeAreaInset(edge: .bottom, spacing: 0) {
                SaveBar(title: "Save", saving: model.saving, error: error, identifier: "save-duty", save: save)
            }
        }
        .interactiveDismissDisabled(model.saving || person != nil || !notes.isEmpty)
        .task { if model.store.needsRefresh { await model.store.refresh() } }
    }

    // The day under the form can move on (midnight): what is known about
    // another day says nothing about this one.
    private var sameDay: Bool { model.day == day }
    private var away: [Int: DutyConflict] { sameDay ? model.away.value ?? [:] : [:] }
    private var onDuty: Set<Int> { sameDay ? model.onDuty(type) : [] }
    private var cantTell: Bool { !sameDay || (model.away.value == nil && model.away.error != nil) }
    private var isChecking: Bool { sameDay && model.away.value == nil && model.away.error == nil }
    private var note: String? {
        cantTell ? "Can't check who is away that day." : isChecking ? "Still checking who is away that day…" : nil
    }

    /// The free first. Somebody away is marked before they are picked.
    private var groups: (Person) -> SoldierPicker.Group {
        let away = away, onDuty = onDuty, type = type
        return { p in
            SoldierPicker.Group(isApart: away[p.id] != nil,
                                detail: [away[p.id].map { "Away: \($0.label)" }, onDuty.contains(p.id) ? "Already on \(type)" : nil]
                                    .compactMap { $0 }.joined(separator: " · "))
        }
    }

    private func save() {
        UIApplication.shared.sendAction(#selector(UIResponder.resignFirstResponder), to: nil, from: nil, for: nil)
        guard let person else {
            error = "Choose a soldier first."
            return
        }
        error = nil
        Task {
            switch await model.add(type, person, notes: notes, on: day) {
            case .saved, .sessionEnded: dismiss()
            case .failed(let message): error = "Not saved. \(message)"
            case .unknown(let message): error = message
            }
        }
    }
}

private struct CantTellWhoIsAway: View {
    let retry: () async -> Void

    var body: some View {
        VStack(alignment: .leading, spacing: 4) {
            AwayWarning(text: "Can't check who is away that day. You can still save this.")
            Button("Check again") { Task { await retry() } }.frame(minHeight: 44).buttonStyle(.borderless)
        }
    }
}

/// Pick somebody from a unit's roster: senior first, searchable, the ones to
/// think twice about in a section of their own.
struct SoldierPicker: View {
    struct Group {
        var isApart = false
        var detail = ""
    }

    @Environment(\.dismiss) private var dismiss
    @Environment(SessionModel.self) private var session
    let store: RosterStore
    let title: String
    var groups: (Person) -> Group = { _ in Group() }
    var note: String?
    /// What picking somebody answers.
    var question: String?
    /// False where picking somebody replaces this screen by itself.
    var pops = true
    let choose: (Person) -> Void
    @State private var search = ""

    var body: some View {
        let term = search.trimmingCharacters(in: .whitespaces)
        let people = store.people.filter { matchesRosterSearch($0, term) }.jsSorted(rankSort)
        List {
            if let question { QuickQuestion(text: question) }
            if let note { Section { AwayWarning(text: note) } }
            section("Free", people.filter { !groups($0).isApart }, titled: people.contains { groups($0).isApart })
            section("Away that day", people.filter { groups($0).isApart }, titled: true)
        }
        .listStyle(.insetGrouped)
        .overlay {
            if store.loadedAt == nil {
                LoadingOrFailed(loading: "Loading roster…", failed: "Can't load the roster",
                                error: store.loadError, isLoading: store.isRefreshing) { await store.refresh() }
            } else if people.isEmpty {
                if term.isEmpty { ContentUnavailableView("No one on this roster yet", systemImage: "person.3") } else { ContentUnavailableView.search(text: term) }
            }
        }
        .searchable(text: $search, placement: .navigationBarDrawer(displayMode: .always), prompt: "Name or rank")
        .autocorrectionDisabled()
        .navigationTitle(title)
        .navigationBarTitleDisplayMode(.inline)
    }

    @ViewBuilder
    private func section(_ title: String, _ people: [Person], titled: Bool) -> some View {
        if !people.isEmpty {
            Section {
                ForEach(people) { p in
                    Button {
                        choose(p)
                        if pops { dismiss() }
                    } label: {
                        VStack(alignment: .leading, spacing: 4) {
                            NameText(p)
                            DetailText([session.subUnit(p.unitId, on: store.unitId)])
                            let detail = groups(p).detail
                            if !detail.isEmpty { AwayWarning(text: detail) }
                        }
                        .frame(maxWidth: .infinity, minHeight: 44, alignment: .leading)
                        .contentShape(Rectangle())
                        .accessibilityElement(children: .combine)
                    }
                    .buttonStyle(.plain)
                    .accessibilityIdentifier("pick-\(p.id)")
                }
            } header: {
                if titled { Text(title) }
            }
        }
    }
}
