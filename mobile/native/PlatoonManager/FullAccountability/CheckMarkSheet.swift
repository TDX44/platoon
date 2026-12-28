import PlatoonCore
import SwiftUI

/// Every way to mark one soldier: how they were reached, needs help,
/// couldn't reach, a note, or clear. Each button saves; the sheet goes once the
/// server has it, so a failure leaves the note where it was typed.
struct CheckMarkSheet: View {
    @Environment(\.dismiss) private var dismiss
    /// Follows the check: another leader may mark them while this is open.
    let entry: CheckEntry
    /// The entry as drawn, result, method, note
    let mark: (CheckEntry, String, String, String) async -> CheckModel.Outcome
    @State private var note: String
    @State private var saving = false
    @State private var error: String?
    @State private var confirmsClose = false

    init(entry: CheckEntry, mark: @escaping (CheckEntry, String, String, String) async -> CheckModel.Outcome) {
        self.entry = entry
        self.mark = mark
        _note = State(initialValue: entry.note)
    }

    private var noteLength: Int { note.trimmingCharacters(in: .whitespacesAndNewlines).unicodeScalars.count }
    private var noteChanged: Bool { checkNoteCut(note) != entry.note }

    var body: some View {
        NavigationStack {
            Form {
                Section {
                    VStack(alignment: .leading, spacing: 4) {
                        NameText(entry)
                        DetailText([entry.unitName, checkStatusContext(entry)])
                        if entry.result != "pending" {
                            FlowRow {
                                Badge(checkResultLabel(entry.result), style: entry.result == "accounted" ? "present"
                                      : entry.result == "help" ? "help" : "unaccounted")
                                DetailText([checkMarkContext(entry)])
                            }
                        }
                    }
                    .accessibilityElement(children: .combine)
                }
                Section {
                    ChoiceGrid(items: CHECK_PICKED_METHODS,
                               isSelected: { entry.result == "accounted" && entry.method == $0 },
                               choose: { save("accounted", $0) }) { method in
                        Text(checkMethodLabel(method)).font(.body.weight(.medium))
                    }
                    .accessibilityIdentifier("check-methods")
                } header: {
                    Text("Accounted for: how?")
                }
                Section {
                    Button { save("help", entry.isDone ? entry.method : "") } label: {
                        Label("Needs help", systemImage: "exclamationmark.triangle.fill").foregroundStyle(Theme.warning).tallRow()
                    }
                    .accessibilityIdentifier("check-help")
                    Button { save("unreached", "") } label: {
                        Label("Couldn\u{2019}t reach", systemImage: "phone.down.fill").foregroundStyle(Theme.danger).tallRow()
                    }
                    .accessibilityIdentifier("check-unreached")
                }
                Section {
                    TextField("Where they are, what they need, when you tried", text: $note, axis: .vertical)
                        .lineLimit(2...5)
                        .accessibilityLabel("Note")
                        .accessibilityIdentifier("check-note")
                        .onChange(of: note) { _, new in
                            // The server refuses more; stop at it rather than cut it off unseen.
                            if new.unicodeScalars.count > CHECK_NOTE_MAX_LEN {
                                note = String(String.UnicodeScalarView(new.unicodeScalars.prefix(CHECK_NOTE_MAX_LEN)))
                            }
                        }
                } header: {
                    Text("Note (optional)")
                } footer: {
                    Text("\(noteLength) of \(CHECK_NOTE_MAX_LEN). Saved with the mark you pick.")
                        .monospacedDigit()
                        .foregroundStyle(noteLength > CHECK_NOTE_MAX_LEN ? Theme.danger : .secondary)
                }
                if entry.result != "pending" {
                    Section {
                        if noteChanged {
                            Button { save(entry.result, entry.method) } label: { Text("Save note").tallRow() }
                                .accessibilityIdentifier("check-save-note")
                        }
                        Button(role: .destructive) { save("pending", "") } label: { Text("Clear mark").tallRow() }
                            .accessibilityIdentifier("check-clear")
                    } footer: {
                        Text("Clearing puts them back on To do and removes the note.")
                    }
                }
            }
            .disabled(saving)
            // The marks are above the note: any scroll towards them clears the keyboard.
            .scrollDismissesKeyboard(.immediately)
            .navigationTitle(personLabel(entry))
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button("Cancel") { if noteChanged { confirmsClose = true } else { dismiss() } }.disabled(saving)
                }
            }
            .safeAreaInset(edge: .bottom, spacing: 0) { status }
        }
        .presentationDetents([.large])
        .interactiveDismissDisabled(saving || noteChanged)
        .alert("Discard your note?", isPresented: $confirmsClose) {
            Button("Discard note", role: .destructive) { dismiss() }
            Button("Keep editing", role: .cancel) {}
        } message: {
            Text("A note is saved with the mark you pick.")
        }
        // A note nobody touched here follows the check, or the next mark would
        // put the old one back over another leader's. A typed one stays.
        .onChange(of: entry.note) { old, new in
            if checkNoteCut(note) == old { note = new }
        }
        .onChange(of: error) { _, new in
            if let new { UIAccessibility.post(notification: .announcement, argument: new) }
        }
    }

    /// At the bottom, where the thumb is, whatever is scrolled off.
    @ViewBuilder
    private var status: some View {
        if saving || error != nil {
            Group {
                if saving {
                    HStack(spacing: 8) { ProgressView(); Text("Saving…") }
                } else if let error {
                    Label(error, systemImage: "exclamationmark.triangle.fill")
                        .foregroundStyle(Theme.danger)
                        .fixedSize(horizontal: false, vertical: true)
                        .accessibilityIdentifier("save-error")
                }
            }
            .font(.subheadline.weight(.medium))
            .frame(maxWidth: .infinity, alignment: .leading)
            .padding(16)
            .background(.bar)
        }
    }

    private func save(_ result: String, _ method: String) {
        guard !saving else { return }
        // Finish the typing first: a field that is disabled while it has the
        // keyboard writes its text back in the middle of the view update.
        UIApplication.shared.sendAction(#selector(UIResponder.resignFirstResponder), to: nil, from: nil, for: nil)
        saving = true
        error = nil
        Task {
            let outcome = await mark(entry, result, method, note)
            saving = false
            switch outcome {
            case .saved, .sessionEnded: dismiss()
            case .failed(let message): error = "Not saved. \(message)"
            case .changed(let message): error = "Not saved: \(message)"
            case .unknown(let message): error = message
            }
        }
    }
}

private extension View {
    /// The whole row is the target, 44 points tall.
    func tallRow() -> some View {
        frame(maxWidth: .infinity, minHeight: 44, alignment: .leading).contentShape(Rectangle())
    }
}
