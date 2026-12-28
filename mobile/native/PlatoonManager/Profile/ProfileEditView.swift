import PlatoonCore
import SwiftUI

/// Rank, name and profile in one form, in the soldier page's order.
struct ProfileEditView: View {
    @Environment(\.dismiss) private var dismiss
    @State private var model: ProfileEditModel
    @State private var confirmsClose = false
    @FocusState private var focus: String?

    init(store: RosterStore, personId: Int, onSaved: @escaping (SoldierProfile) -> Void) {
        let model = ProfileEditModel(store: store, personId: personId)
        model.onSaved = onSaved
        _model = State(initialValue: model)
    }

    var body: some View {
        NavigationStack {
            ScrollViewReader { proxy in
                Group {
                    if let draft = model.draft, let identity = model.identity {
                        Form {
                            who(identity)
                            contact(draft)
                            family
                            administrative
                            readiness(draft)
                            Section { typed("profile_notes", "Notes", Typing(capitals: .sentences, lines: true)) }
                        }
                        .disabled(model.saving)
                        .scrollDismissesKeyboard(.interactively)
                        .safeAreaInset(edge: .bottom, spacing: 0) {
                            SaveBar(title: "Save", saving: model.saving, error: model.saveError, identifier: "save-profile") { save(proxy) }
                        }
                    } else {
                        // No form without the profile: an empty box would read as
                        // a field nobody had filled in.
                        LoadingOrFailed(loading: "Loading profile…", failed: "Can't load the profile",
                                        error: model.loaded.error, isLoading: model.loaded.isLoading) { await model.start() }
                    }
                }
            }
            .navigationTitle(model.name)
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button("Cancel") { if model.isDirty { confirmsClose = true } else { dismiss() } }.disabled(model.saving)
                }
            }
        }
        .interactiveDismissDisabled(model.isDirty || model.saving)
        .task { await model.start() }
        .onChange(of: focus) { old, _ in if let old { model.left(old) } }
        .alert("Discard your changes?", isPresented: $confirmsClose) {
            Button("Discard changes", role: .destructive) { dismiss() }
            Button("Keep editing", role: .cancel) {}
        }
    }

    private func save(_ proxy: ScrollViewProxy) {
        // Finish the typing first: a field disabled while it has the keyboard
        // writes its text back in the middle of the view update.
        focus = nil
        Task {
            switch await model.save() {
            case .saved, .sessionEnded: dismiss()
            case .notSaved(let field):
                guard let field else { return }
                withAnimation(nil) { proxy.scrollTo(field, anchor: .center) }
                // iOS 17 drops the focus of a form that is still disabled.
                try? await Task.sleep(for: .milliseconds(100))
                focus = field
            }
        }
    }

    // MARK: - Groups

    private func who(_ identity: IdentityDraft) -> some View {
        Section("Rank and name") {
            ListField(label: "Rank", options: RANK_ORDER, value: bindIdentity("rank", \.rank), error: model.error("rank"), id: "rank").id("rank")
            TypedField(label: "Last name", text: bindIdentity("last", \.last), error: model.error("last"), id: "last", focus: $focus).id("last")
            TypedField(label: "First name", text: bindIdentity("first", \.first), error: model.error("first"), id: "first", focus: $focus).id("first")
            Toggle("Doesn't attend formation", isOn: bindIdentity("no_formation", \.noFormation))
                .accessibilityIdentifier("field-no_formation")
        }
    }

    private func contact(_ draft: ProfileDraft) -> some View {
        Section("Contact") {
            phone("phone", "Phone")
            typed("email", "Email", Typing(keyboard: .emailAddress, capitals: .never))
            if !draft.base.oldAddress.isEmpty {
                OldText(title: "Address on file", text: draft.base.oldAddress, hint: "From before addresses had parts. Type it in below, then discard this.",
                        discarded: bind("address", \.discardsOldAddress))
                    .id("address")
            }
            typed("address_street", "Street")
            typed("address_street2", "Apartment, unit")
            typed("address_city", "City")
            list("address_state", "State", US_STATES)
            typed("address_zip", "ZIP", Typing(keyboard: .numbersAndPunctuation, capitals: .never))
        }
    }

    private var family: some View {
        Section("Emergency & family") {
            typed("emergency_name", "Emergency contact")
            phone("emergency_phone", "Emergency phone")
            typed("spouse_dependents", "Spouse / dependents")
            typed("next_of_kin", "Next of kin")
        }
    }

    private var administrative: some View {
        Section("Administrative") {
            typed("dod_id", "DOD ID", Typing(keyboard: .numberPad, capitals: .never))
            date("dob", "Date of birth")
            date("date_of_rank", "Date of rank")
            typed("mos", "MOS", Typing(keyboard: .asciiCapable, capitals: .characters))
            list("clearance", "Clearance", CLEARANCES)
            date("ets_date", "ETS date")
            typed("section", "Section / team")
        }
    }

    private func readiness(_ draft: ProfileDraft) -> some View {
        Section("Readiness") {
            typed("flags", "Flags", Typing(capitals: .sentences))
            date("medical_date", "Medical")
            date("dental_date", "Dental")
            weapons(draft)
        }
    }

    @ViewBuilder
    private func weapons(_ draft: ProfileDraft) -> some View {
        if !draft.base.oldWeapons.isEmpty {
            OldText(title: "Weapons qual on file", text: draft.base.oldWeapons,
                    hint: "From before weapons were a list. Adding a weapon below replaces it.",
                    discarded: bind("weapons_qual", \.discardsOldWeapons))
        }
        ForEach(draft.weapons) { row in
            WeaponRowView(row: row, change: { weapon, date in
                model.edit("weapons_qual") { $0.setWeapon(row.id, weapon: weapon, date: date) }
            }, remove: { model.edit("weapons_qual") { $0.removeWeapon(row.id) } })
        }
        Button { model.edit("weapons_qual") { $0.addWeapon() } } label: { Label("Add weapon", systemImage: "plus") }
            .accessibilityIdentifier("add-weapon")
            .id("weapons_qual")
        if let error = model.error("weapons_qual") { FieldError(text: error) }
    }

    // MARK: - Fields

    private func bind<V>(_ key: String, _ path: WritableKeyPath<ProfileDraft, V>) -> Binding<V> {
        let fallback = model.draft![keyPath: path]
        return Binding(get: { model.draft?[keyPath: path] ?? fallback }, set: { new in model.edit(key) { $0[keyPath: path] = new } })
    }

    private func bindIdentity<V>(_ key: String, _ path: WritableKeyPath<IdentityDraft, V>) -> Binding<V> {
        let fallback = model.identity![keyPath: path]
        return Binding(get: { model.identity?[keyPath: path] ?? fallback }, set: { new in model.editIdentity(key) { $0[keyPath: path] = new } })
    }

    private func typed(_ key: String, _ label: String, _ typing: Typing = Typing()) -> some View {
        TypedField(label: label, text: bind(key, \.[key]), typing: typing, error: model.error(key), id: key, focus: $focus).id(key)
    }

    private func phone(_ key: String, _ label: String) -> some View {
        PhoneField(label: label, phone: bind(key, \.[phone: key]), error: model.error(key), id: key, focus: $focus).id(key)
    }

    private func date(_ key: String, _ label: String) -> some View {
        DateField(label: label, value: bind(key, \.[key]), error: model.error(key), id: key).id(key)
    }

    private func list(_ key: String, _ label: String, _ options: [String]) -> some View {
        ListField(label: label, options: options, value: bind(key, \.[key]), error: model.error(key), id: key).id(key)
    }
}

private struct WeaponRowView: View {
    let row: ProfileDraft.WeaponRow
    let change: (_ weapon: String?, _ date: String?) -> Void
    let remove: () -> Void

    var body: some View {
        VStack(alignment: .leading, spacing: 4) {
            ListField(label: "Weapon", options: [""] + WEAPONS, value: Binding(get: { row.weapon }, set: { change($0, nil) }), id: "weapon-\(row.id)")
            DateField(label: "Qualified", value: Binding(get: { row.date }, set: { change(nil, $0) }), id: "weapon-date-\(row.id)")
            Button("Remove \(row.weapon.isEmpty ? "this weapon" : row.weapon)", role: .destructive, action: remove)
                .buttonStyle(.borderless)
                .frame(minHeight: 44)
        }
    }
}
