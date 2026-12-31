import PlatoonCore
import SwiftUI

/// A sentence in, absences out, each one checked and saved by the leader.
struct QuickAddView: View {
    @Bindable var model: QuickAddModel
    let close: () -> Void
    @State private var confirmsClose = false
    @State private var changesSoldier = false
    @FocusState private var typing: Bool
    @Environment(\.dynamicTypeSize) private var typeSize

    var body: some View {
        Group {
            if let item = model.current {
                if let person = item.person {
                    StatusSheet(store: model.store, target: .proposal(person, item.proposal), review: review(item))
                        .id(item.id)
                        .sheet(isPresented: $changesSoldier) { otherSoldier }
                } else {
                    whoIsIt(item)
                }
            } else {
                compose
            }
        }
        .interactiveDismissDisabled(model.isReading || model.current != nil || !model.text.isEmpty)
        .onChange(of: model.isFinished) { _, done in if done { close() } }
        .alert(closeTitle, isPresented: $confirmsClose) {
            Button("Discard \(model.left)", role: .destructive, action: close)
            Button("Keep going", role: .cancel) {}
        } message: {
            Text(model.left == 1 ? "It has not been booked. What you have saved already stays."
                 : "They have not been booked. What you have saved already stays.")
        }
        .task { await model.loadRoster() }
    }

    private var closeTitle: String {
        "\(model.left) \(model.left == 1 ? "absence is" : "absences are") not saved"
    }

    private func review(_ item: QuickAddModel.Item) -> StatusSheet.Review {
        StatusSheet.Review(position: model.position, proposal: item.proposal, close: { confirmsClose = true },
                           skip: { model.skip() }, changeSoldier: { changesSoldier = true }, saved: { model.saved() })
    }

    // MARK: - Typing

    private var compose: some View {
        NavigationStack {
            Form {
                // First, because below the box it would be under the keyboard.
                Section {
                    Text("This text and the ranks, names and TDY lists of \(model.unitName) go to Claude, an AI service. Nothing is booked until you check it and press Save.")
                        .font(.subheadline).foregroundStyle(.secondary)
                }
                .listRowBackground(Color.clear)
                .listRowInsets(EdgeInsets(top: 0, leading: 20, bottom: 0, trailing: 20))
                Section {
                    TextField("Smith is going to Fort Bliss for 2 weeks starting Jan 1 for live aircraft",
                              text: $model.text, axis: .vertical)
                        .lineLimit(3...10)
                        .focused($typing)
                        .tapsAnywhere { typing = true }
                        .disabled(model.isReading)
                        .accessibilityLabel("What's happening?")
                        .accessibilityIdentifier("quick-text")
                } header: {
                    Text("What's happening?")
                } footer: {
                    let left = QUICK_ADD_MAX_TEXT - model.text.unicodeScalars.count
                    if left < 100 {
                        Text(left < 0 ? "\(-left) characters too long" : "\(left) characters left")
                            .foregroundStyle(left < 0 ? Theme.danger : .secondary).monospacedDigit()
                    }
                }
            }
            .contentMargins(.top, 12, for: .scrollContent)
            .listSectionSpacing(12)
            .scrollDismissesKeyboard(.interactively)
            .navigationTitle("Quick add absence")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar { ToolbarItem(placement: .cancellationAction) { Button("Cancel", action: close) } }
            .safeAreaInset(edge: .bottom, spacing: 0) {
                SaveBar(title: model.wait > 0 ? "Try again in \(model.wait) s" : "Fill in the form", saving: model.isReading, error: model.message,
                        identifier: "read-it", savingTitle: "Reading…", disabled: !model.canRead) {
                    typing = false
                    model.read()
                }
            }
        }
        // At the largest sizes the keyboard would cover the note.
        .onAppear { typing = !typeSize.isAccessibilitySize }
    }

    // MARK: - Who

    /// Over the form, which keeps what was changed on it.
    private var otherSoldier: some View {
        NavigationStack {
            SoldierPicker(store: model.store, title: "Change soldier") { model.choose($0) }
                .toolbar { ToolbarItem(placement: .cancellationAction) { Button("Cancel") { changesSoldier = false } } }
        }
    }

    /// Nobody clearly matched the name.
    private func whoIsIt(_ item: QuickAddModel.Item) -> some View {
        NavigationStack {
            SoldierPicker(store: model.store, title: model.position, question: whoQuestion(item), pops: false) { model.choose($0) }
                .toolbar {
                    ToolbarItem(placement: .cancellationAction) { Button("Close") { confirmsClose = true } }
                    ToolbarItem(placement: .primaryAction) {
                        Button("Skip") { model.skip() }.accessibilityIdentifier("skip-proposal")
                    }
                }
        }
    }

    private func whoQuestion(_ item: QuickAddModel.Item) -> String {
        let p = item.proposal
        let what = [p.status.isEmpty ? "" : statusLabel(p.status), absenceRange(from: p.fromDate, to: p.toDate)]
            .filter { !$0.isEmpty }.joined(separator: ", ")
        let who = "Who is " + (p.name.isEmpty ? "this" : "\u{201C}\(p.name)\u{201D}") + (what.isEmpty ? "?" : "? (\(what))")
        return [who, p.question].filter { !$0.isEmpty }.joined(separator: "\n")
    }
}

/// What to check before saving: on its own tint, at the very top.
struct QuickQuestion: View {
    let text: String

    var body: some View {
        Section {
            HStack(alignment: .firstTextBaseline, spacing: 8) {
                Image(systemName: "questionmark.circle.fill").accessibilityHidden(true)
                Text(text).fixedSize(horizontal: false, vertical: true)
            }
            .font(.body.weight(.medium))
            .foregroundStyle(Theme.warning)
            .accessibilityElement(children: .combine)
            .accessibilityIdentifier("proposal-question")
        }
        .listRowBackground(Theme.warningSoft)
    }
}
