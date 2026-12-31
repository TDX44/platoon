import PlatoonCore
import SwiftUI

/// After the last soldier: the count, who has no answer yet and why, who was
/// not asked, and the report. It says "complete" only when the server has every
/// answer.
struct FormationDoneView: View {
    @Environment(\.dynamicTypeSize) private var typeSize
    let model: FormationModel
    let makeReport: () -> Void
    @AccessibilityFocusState private var focusOnHeading: Bool

    var body: some View {
        let tally = model.tally
        let open = model.unanswered
        List {
            Section { summary(tally, open) }
            if !open.isEmpty {
                Section("No answer yet") {
                    ForEach(open) { p in
                        row(p, model.problems[p.id] ?? "Unaccounted", isProblem: model.problems[p.id] != nil) {
                            Button("Answer") { model.ask([p]) }.accessibilityLabel("Answer for \(personLabel(p))")
                        }
                    }
                }
            }
            if !model.known.isEmpty {
                Section("Already on the books, not asked") {
                    ForEach(model.known) { p in
                        row(p, formationNow(p, today: model.day)?.replacingOccurrences(of: "Now: ", with: "") ?? "", isProblem: false) {
                            // The dots mean it asks first, as on the roster.
                            Button(markPresentPlan(p, today: model.day) == .endsAbsence ? "Actually here…" : "Actually here") { model.actuallyHere(p) }
                                .accessibilityLabel("\(personLabel(p)) is actually here")
                                .disabled(model.isSaving(p.id))
                        }
                    }
                }
            }
        }
        .listStyle(.insetGrouped)
        .safeAreaInset(edge: .bottom, spacing: 0) { actions(open) }
        .onAppear { focusOnHeading = true }
    }

    // MARK: - The count

    private func summary(_ t: FormationTally, _ open: [Person]) -> some View {
        VStack(alignment: .leading, spacing: 12) {
            let layout = typeSize.isAccessibilitySize
                ? AnyLayout(VStackLayout(alignment: .leading, spacing: 8)) : AnyLayout(HStackLayout(spacing: 12))
            layout {
                if t.saving > 0 { ProgressView() }
                else {
                    Image(systemName: model.isComplete ? "checkmark.circle.fill" : "exclamationmark.triangle.fill")
                        .foregroundStyle(model.isComplete ? Theme.done : Theme.danger)
                        .accessibilityHidden(true)
                }
                Text(heading(t, open)).fixedSize(horizontal: false, vertical: true)
            }
            .font(.title2.bold())
            .dynamicTypeSize(...DynamicTypeSize.accessibility3)
            .accessibilityElement(children: .combine)
            .accessibilityAddTraits(.isHeader)
            .accessibilityFocused($focusOnHeading)
            .accessibilityIdentifier("formation-heading")
            if let note = model.note { Text(note).font(.subheadline) }
            if model.isComplete, t.assigned > 0, model.note == nil {
                Text(model.run.ids.isEmpty ? "Everyone was already accounted for."
                     : "\(model.run.ids.count) \(model.run.ids.count == 1 ? "soldier" : "soldiers") counted just now.")
                    .font(.subheadline).foregroundStyle(.secondary)
            }
            // "Complete" is of those who attend. The roster still counts the others.
            if t.saving == 0, !notAttending.isEmpty {
                Label(notAttending.count == 1
                      ? "\(personLabel(notAttending[0])) doesn't attend formation and is still unaccounted. Mark them on the roster."
                      : "\(notAttending.count) soldiers who don't attend formation are still unaccounted. Mark them on the roster.",
                      systemImage: "exclamationmark.triangle.fill")
                    .font(.subheadline.weight(.medium)).foregroundStyle(Theme.warning)
                    .fixedSize(horizontal: false, vertical: true)
                    .accessibilityIdentifier("formation-not-attending")
            }
            numbers(t)
            if let error = model.store.loadError {
                Label("\(error) These numbers may miss what others marked since \(model.store.loadedAt?.formatted(date: .omitted, time: .shortened) ?? "then").",
                      systemImage: "wifi.exclamationmark")
                    .font(.subheadline).foregroundStyle(Theme.warning)
            }
        }
        .padding(.vertical, 8)
    }

    private var notAttending: [Person] {
        model.store.people.filter { $0.noFormation && isUnaccounted($0, today: model.day) }
    }

    private func heading(_ t: FormationTally, _ open: [Person]) -> String {
        if t.saving > 0 { return "Saving \(t.saving) \(t.saving == 1 ? "answer" : "answers")…" }
        if t.unaccounted > 0 { return "\(t.unaccounted) still unaccounted" }
        if !open.isEmpty { return "\(open.count) \(open.count == 1 ? "answer" : "answers") not saved" }
        return t.assigned == 0 ? "No one to ask" : "Accountability complete"
    }

    private func numbers(_ t: FormationTally) -> some View {
        let layout = typeSize.isAccessibilitySize
            ? AnyLayout(VStackLayout(alignment: .leading, spacing: 4)) : AnyLayout(HStackLayout(alignment: .top, spacing: 24))
        return layout {
            number(t.present, "present")
            number(t.away, "away")
            if t.unaccounted > 0 { number(t.unaccounted, "unaccounted") }
            number(t.assigned, "assigned")
        }
        .accessibilityElement(children: .combine)
        .accessibilityIdentifier("formation-tally")
    }

    private func number(_ n: Int, _ label: String) -> some View {
        VStack(alignment: .leading, spacing: 0) {
            Text("\(n)").font(.title.bold()).monospacedDigit()
            Text(label).font(.subheadline).foregroundStyle(.secondary)
        }
        .accessibilityElement(children: .combine)
    }

    // MARK: - Rows

    private func row(_ p: Person, _ detail: String, isProblem: Bool, @ViewBuilder _ button: () -> some View) -> some View {
        let layout = typeSize.isAccessibilitySize
            ? AnyLayout(VStackLayout(alignment: .leading, spacing: 8)) : AnyLayout(HStackLayout(spacing: 12))
        return layout {
            VStack(alignment: .leading, spacing: 4) {
                Text(p.rank.isEmpty ? lastFirst(p) : "\(p.rank) \(lastFirst(p))").font(.body.weight(.medium))
                if !detail.isEmpty {
                    Text(detail).font(.subheadline).foregroundStyle(isProblem ? Theme.danger : .secondary)
                }
            }
            .fixedSize(horizontal: false, vertical: true)
            .frame(maxWidth: .infinity, alignment: .leading)
            .accessibilityElement(children: .combine)
            if model.isSaving(p.id) { ProgressView().accessibilityLabel("Saving") }
            button()
                .buttonStyle(.bordered)
                .controlSize(.large)
        }
    }

    // MARK: - What next

    private func actions(_ open: [Person]) -> some View {
        VStack(spacing: 8) {
            if open.isEmpty {
                Button("Make the report") { if model.acceptsTap() { makeReport() } }
                    .buttonStyle(PrimaryButtonStyle())
                    .accessibilityIdentifier("formation-report")
            } else {
                ButtonRow {
                    Button("Make the report") { if model.acceptsTap() { makeReport() } }
                        .buttonStyle(SecondaryButtonStyle())
                        .accessibilityIdentifier("formation-report")
                    Button(open.count == 1 ? "Ask again" : "Ask all \(open.count) again") { model.ask(open) }
                        .buttonStyle(PrimaryButtonStyle())
                        .accessibilityIdentifier("formation-ask-again")
                }
            }
            if let previous = model.previous {
                Button { model.back() } label: {
                    Label("Back to \(personLabel(previous))", systemImage: "chevron.backward")
                        .frame(minHeight: 44).contentShape(Rectangle())
                }
            }
        }
        .dynamicTypeSize(...FormationCardView.largestControl)
        .padding(.horizontal, 16)
        .padding(.top, 12)
        .padding(.bottom, 4)
        .frame(maxWidth: .infinity)
        .background(.bar)
    }
}
