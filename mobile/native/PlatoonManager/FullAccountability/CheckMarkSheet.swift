import PlatoonCore
import SwiftUI

/// Every way to mark one soldier: how they were reached, needs assistance,
/// couldn't reach, a note, or clear. Each button saves and closes.
struct CheckMarkSheet: View {
    @Environment(\.dismiss) private var dismiss
    let entry: CheckEntry
    /// result, method, note
    let mark: (String, String, String) -> Void
    @State private var note: String

    init(entry: CheckEntry, mark: @escaping (String, String, String) -> Void) {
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
                    Text("Accounted for")
                } footer: {
                    Text("How they were reached.")
                }
                Section {
                    Button { save("help", entry.result == "help" ? entry.method : "") } label: {
                        Label("Needs assistance", systemImage: "exclamationmark.triangle.fill").foregroundStyle(Theme.warning)
                    }
                    .frame(minHeight: 44)
                    .accessibilityIdentifier("check-help")
                    Button { save("unreached", "") } label: {
                        Label("Couldn\u{2019}t reach", systemImage: "phone.down.fill").foregroundStyle(Theme.danger)
                    }
                    .frame(minHeight: 44)
                    .accessibilityIdentifier("check-unreached")
                }
                Section {
                    TextField("Where they are, what they need, when you tried", text: $note, axis: .vertical)
                        .lineLimit(2...5)
                        .accessibilityIdentifier("check-note")
                        .onChange(of: note) { _, new in
                            // The server refuses more; stop at it rather than cut it off unseen.
                            if new.unicodeScalars.count > CHECK_NOTE_MAX_LEN {
                                note = String(String.UnicodeScalarView(new.unicodeScalars.prefix(CHECK_NOTE_MAX_LEN)))
                            }
                        }
                } header: {
                    Text("Note")
                } footer: {
                    Text("\(noteLength) of \(CHECK_NOTE_MAX_LEN). Saved with the mark you pick.")
                        .monospacedDigit()
                        .foregroundStyle(noteLength > CHECK_NOTE_MAX_LEN ? Theme.danger : .secondary)
                }
                if entry.result != "pending" {
                    Section {
                        if noteChanged {
                            Button("Save note") { save(entry.result, entry.method) }
                                .frame(minHeight: 44)
                                .accessibilityIdentifier("check-save-note")
                        }
                        Button("Clear mark", role: .destructive) { save("pending", "") }
                            .frame(minHeight: 44)
                            .accessibilityIdentifier("check-clear")
                    } footer: {
                        Text("Clearing puts them back on To do and removes the note.")
                    }
                }
            }
            .navigationTitle(personLabel(entry))
            .navigationBarTitleDisplayMode(.inline)
            .toolbar { ToolbarItem(placement: .cancellationAction) { Button("Cancel") { dismiss() } } }
        }
        .presentationDetents([.large])
    }

    private func save(_ result: String, _ method: String) {
        mark(result, method, note)
        dismiss()
    }
}
