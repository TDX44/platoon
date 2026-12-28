import PlatoonCore
import SwiftUI

/// Books an absence, or edits one. An edit starts from the server's row, not
/// from what the roster remembers, and saves over that row.
struct StatusSheet: View {
    @Environment(\.dismiss) private var dismiss
    @Environment(SessionModel.self) private var session
    let store: RosterStore
    let target: StatusFormTarget
    /// Set when this is one of quick add's proposals.
    var review: Review?

    /// Quick add's proposals come through this form one after another, so
    /// closing and saving mean something else there.
    struct Review {
        /// "2 of 5"
        let position: String
        let proposal: QuickProposal
        let close: () -> Void
        let skip: () -> Void
        let changeSoldier: () -> Void
        let saved: () -> Void
    }

    /// Nil while the running absence is being looked up.
    @State private var draft: AbsenceDraft?
    @State private var lookupError: String?
    @State private var saveError: String?
    @State private var saving = false
    @State private var wouldEnd: Absence?
    @State private var changed = false

    private var person: Person { target.person }
    private var name: String { personLabel(person) }

    var body: some View {
        NavigationStack {
            Group {
                if let draft {
                    StatusForm(draft: Binding(get: { self.draft ?? draft }, set: { edit($0) }),
                               store: store, person: person, review: review)
                        .disabled(saving)
                        .safeAreaInset(edge: .bottom, spacing: 0) {
                            SaveBar(title: "Save", saving: saving, error: saveError, identifier: "save-status") { save() }
                        }
                } else if let lookupError {
                    ContentUnavailableView {
                        Label("Can't open the current status", systemImage: "wifi.exclamationmark")
                    } description: {
                        Text(lookupError)
                    } actions: {
                        Button("Try again") { Task { await findRunning() } }.buttonStyle(.bordered).controlSize(.large)
                    }
                } else {
                    ProgressView("Finding the current absence…")
                }
            }
            .navigationTitle(review?.position ?? (target.isEdit ? "Edit status" : "Set status"))
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button(review == nil ? "Cancel" : "Close") { review?.close() ?? dismiss() }.disabled(saving)
                }
                if let review {
                    ToolbarItem(placement: .primaryAction) {
                        Button("Skip", action: review.skip).disabled(saving).accessibilityIdentifier("skip-proposal")
                    }
                }
            }
        }
        .interactiveDismissDisabled(changed || saving || review != nil)
        .task { await start() }
        .alert("End \(name)'s current absence?",
               isPresented: Binding(get: { wouldEnd != nil }, set: { if !$0 { wouldEnd = nil } }),
               presenting: wouldEnd) { running in
            Button("End \(absenceNoun(running.status)) and save", role: .destructive) { save(ending: running) }
            Button("Go back", role: .cancel) {}
        } message: { running in
            Text("\([absenceTitle(running), running.notes].filter { !$0.isEmpty }.joined(separator: ", ")).\n\nOnly one absence can be current. Saving this ends that one now, and it can't be undone.")
        }
    }

    // MARK: - Work

    private func edit(_ new: AbsenceDraft) {
        // A text field writes its value again as it loses focus, which is what
        // happens during a save. That must not wipe the error the save left.
        guard new != draft else { return }
        draft = new
        changed = true
        saveError = nil
    }

    private func start() async {
        guard draft == nil else { return }
        switch target {
        case .new: draft = AbsenceDraft(today: store.today)
        case .proposal(_, let p): draft = AbsenceDraft(proposal: p, today: store.today)
        case .row(_, let row): draft = AbsenceDraft(editing: row, today: store.today)
        case .running: await findRunning()
        }
        if store.settings == nil { await store.loadSettings() }
    }

    private func findRunning() async {
        lookupError = nil
        do {
            guard let row = try await store.absences(of: person.id).first(where: { $0.state == "active" }) else {
                // Never book a new one in its place without being asked.
                session.notices.report(person.id, "\(name) has no current absence on the server. The roster has been refreshed.")
                dismiss()
                await store.refresh()
                return
            }
            draft = AbsenceDraft(editing: row, today: store.today)
        } catch {
            if let message = await session.absorb(error) { lookupError = message }
        }
    }

    private func save(ending acknowledged: Absence? = nil) {
        guard draft != nil, !saving else { return }
        // Finish the typing first: a field that is disabled while it has the
        // keyboard writes its text back in the middle of the view update.
        UIApplication.shared.sendAction(#selector(UIResponder.resignFirstResponder), to: nil, from: nil, for: nil)
        guard let draft else { return }
        saveError = draft.problem(today: store.today)
        guard saveError == nil else { return }
        saving = true
        Task {
            let outcome = await store.save(draft, for: person.id, ending: acknowledged)
            saving = false
            switch outcome {
            case .saved: review?.saved() ?? dismiss()
            case .wouldEnd(let running): wouldEnd = running
            case .failed(let message): saveError = "Not saved. \(message)"
            case .unknown(let message): saveError = message
            case .sessionEnded: dismiss()
            }
        }
    }
}

/// The fields: status, dates, and whatever that status needs besides.
private struct StatusForm: View {
    @Binding var draft: AbsenceDraft
    let store: RosterStore
    let person: Person
    let review: StatusSheet.Review?

    private var today: String { store.today }
    private var duty: DutyDay { store.session.dutyDay }
    private var needsEnd: Bool { draft.status == "leave" || draft.status == "pass" }

    var body: some View {
        Form {
            if let review { reviewed(review) }
            Section {
                ChoiceGrid(items: ABSENCE_STATUSES, isSelected: { $0 == draft.status }, choose: { draft.status = $0 }) { status in
                    // Not a Label: a Form spaces one for a full-width row, and
                    // "Excused" then breaks in two on a small phone.
                    HStack(spacing: 6) {
                        Image(systemName: Theme.symbol(status)).accessibilityHidden(true)
                        Text(statusLabel(status)).lineLimit(1).minimumScaleFactor(0.8)
                    }
                    .font(.subheadline.weight(.medium))
                }
                .listRowInsets(EdgeInsets(top: 12, leading: 12, bottom: 12, trailing: 12))
            } header: {
                // Whose status this is: the mistake to avoid is the wrong row.
                Text(fullLabel(person))
                    .font(.headline).foregroundStyle(.primary).textCase(nil)
            }
            if !draft.status.isEmpty { dates }
            if draft.status == "tdy" { tdy }
            if let field = REASON_FIELDS[draft.status] { reason(field) }
            if !draft.keptNotes.isEmpty {
                Section { LabeledContent("Note kept", value: draft.keptNotes) }
            }
        }
        .scrollDismissesKeyboard(.interactively)
        // The pickers count days on the organization's calendar, not the phone's.
        .environment(\.calendar, duty.calendar)
        .environment(\.timeZone, duty.timeZone)
    }

    /// Before anything else: what quick add was unsure of, and who it took the
    /// sentence to be about.
    @ViewBuilder
    private func reviewed(_ review: StatusSheet.Review) -> some View {
        if !review.proposal.question.isEmpty { QuickQuestion(text: review.proposal.question) }
        Section {
            if !review.proposal.name.isEmpty { LabeledContent("You wrote", value: review.proposal.name) }
            LabeledContent("Soldier", value: fullLabel(person))
            Button("Change soldier", action: review.changeSoldier).accessibilityIdentifier("change-soldier")
        }
    }

    // MARK: - Dates

    private var dates: some View {
        Section {
            if draft.datesFixedToToday(today) {
                LabeledContent("Date", value: "Today, \(duty.label(for: today))")
            } else {
                if draft.needsStart {
                    // A picker always shows a day, which would read as chosen.
                    Button { draft.setFrom(today) } label: { Label("Choose start date (required)", systemImage: "calendar") }
                        .accessibilityIdentifier("add-start")
                } else {
                    DatePicker("Starts", selection: day(draft.from) { draft.setFrom($0) }, displayedComponents: .date)
                        .accessibilityIdentifier("starts")
                }
                if draft.to.isEmpty {
                    Button { draft.setTo(max(draft.from, today)) } label: {
                        Label(needsEnd ? "Choose end date (required)" : "Add end date", systemImage: "calendar")
                    }
                    .accessibilityIdentifier("add-end")
                } else {
                    DatePicker("Ends", selection: day(draft.to) { draft.setTo($0) },
                               in: (duty.date(from: draft.from) ?? .distantPast)..., displayedComponents: .date)
                        .accessibilityIdentifier("ends")
                    if !needsEnd {
                        Button("Remove end date") { draft.setTo("") }
                    }
                }
            }
        } header: {
            Text("Dates")
        } footer: {
            Text(summary)
        }
    }

    private func day(_ value: String, _ set: @escaping (String) -> Void) -> Binding<Date> {
        Binding(get: { duty.date(from: value) ?? duty.date(from: today) ?? Date() }, set: { set(duty.string(for: $0)) })
    }

    /// The window in words, so a wrong end date is read before it is saved.
    private var summary: String {
        let w = draft.window(today: today)
        if draft.datesFixedToToday(today) { return "Ends by itself tonight." }
        var parts: [String] = []
        if w.to.isEmpty {
            parts.append(needsEnd ? "" : "No end date: it runs until you end it.")
        } else if let from = duty.date(from: w.from), let to = duty.date(from: w.to),
                  let n = duty.calendar.dateComponents([.day], from: from, to: to).day {
            parts.append("\(n + 1) \(n == 0 ? "day" : "days"), \(absenceRange(from: w.from, to: w.to)).")
        }
        if w.from > today {
            parts.append("\(personLabel(person)) stays on the roster as they are until \(formatDateShort(w.from)).")
        }
        return parts.filter { !$0.isEmpty }.joined(separator: " ")
    }

    // MARK: - TDY

    @ViewBuilder
    private var tdy: some View {
        Section {
            PickField(title: "School", list: store.settings?.tdySchools ?? [], value: $draft.school)
            PickField(title: "Location", list: store.settings?.tdyLocations ?? [], value: $draft.location)
        } header: {
            Text("TDY")
        } footer: {
            if store.settings == nil, store.settingsError != nil {
                Text("Your unit's lists didn't load. Pick Other to type it in.")
            }
        }
    }

    // MARK: - Reason

    private func reason(_ field: ReasonField) -> some View {
        Section(field.label) {
            TextField(field.placeholder, text: $draft.reason, axis: .vertical)
                .accessibilityLabel(field.label)
                .accessibilityIdentifier("reason")
            ChoiceGrid(items: field.options, isSelected: { $0 == draft.reason }, choose: { draft.reason = $0 }) { option in
                Text(option).font(.subheadline).multilineTextAlignment(.center)
            }
            .listRowInsets(EdgeInsets(top: 12, leading: 12, bottom: 12, trailing: 12))
        }
    }
}

/// One of the unit's own TDY lists, in the unit's own order, with free text
/// for anything that is not on it.
private struct PickField: View {
    let title: String
    let list: [String]
    @Binding var value: String
    @State private var choseOther = false

    private enum Choice: Hashable { case none, listed(String), other }

    private var choice: Choice {
        if choseOther { return .other }
        if value.isEmpty { return .none }
        return list.contains(value) ? .listed(value) : .other
    }

    var body: some View {
        Picker(title, selection: Binding(get: { choice }, set: { choose($0) })) {
            Text("None").tag(Choice.none)
            ForEach(Array(list.enumerated()), id: \.offset) { Text($0.element).tag(Choice.listed($0.element)) }
            Text("Other…").tag(Choice.other)
        }
        .pickerStyle(.navigationLink)
        .accessibilityIdentifier("pick-\(title)")
        if choice == .other {
            TextField("\(title) name", text: Binding(get: { value }, set: { choseOther = true; value = $0 }))
                .accessibilityIdentifier("other-\(title)")
        }
    }

    private func choose(_ new: Choice) {
        switch new {
        case .none: choseOther = false; value = ""
        case .listed(let item): choseOther = false; value = item
        case .other:
            // Start typing afresh, not over a name from the list.
            if choice != .other { value = "" }
            choseOther = true
        }
    }
}
