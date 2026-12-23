import Observation
import PlatoonCore
import SwiftUI

/// What a screen is asking about a soldier: the question before an absence is
/// ended, or the status form. Each screen has its own.
@Observable
@MainActor
final class SoldierActionState {
    var ending: RosterStore.EndAbsencePrompt?
    var form: StatusFormTarget?

    func markPresent(_ id: Int, in store: RosterStore) {
        if case .needsConfirmation(let prompt) = store.markPresent(id) { ending = prompt }
    }
}

/// Which form to open.
enum StatusFormTarget: Identifiable {
    /// A new absence.
    case new(Person)
    /// The one running now; the form finds it first.
    case running(Person)
    /// This row, from the soldier's page.
    case row(Person, Absence)
    /// A new absence, filled in from what quick add read.
    case proposal(Person, QuickProposal)

    var person: Person {
        switch self {
        case .new(let p), .running(let p), .row(let p, _), .proposal(let p, _): return p
        }
    }

    var isEdit: Bool {
        switch self {
        case .new, .proposal: return false
        case .running, .row: return true
        }
    }

    var id: String {
        switch self {
        case .new(let p): return "new-\(p.id)"
        case .running(let p): return "running-\(p.id)"
        case .row(_, let a): return "row-\(a.id)"
        case .proposal(let p, _): return "proposal-\(p.id)"
        }
    }
}

/// The things that can be done to a soldier, from their state: the row's menu,
/// its long press and the soldier's page all offer the same ones.
struct SoldierActionButtons: View {
    let person: Person
    let store: RosterStore
    let state: SoldierActionState

    var body: some View {
        let plan = markPresentPlan(person, today: store.today)
        Group {
            if plan == .alreadyPresent {
                Button { store.unmarkPresent(person.id) } label: { Label("Unmark present", systemImage: "arrow.uturn.backward") }
            } else {
                Button { state.markPresent(person.id, in: store) } label: {
                    // The dots mean it asks first. A bare tick in a menu would
                    // read as "already on".
                    Label(plan == .endsAbsence ? "Mark present…" : "Mark present", systemImage: "checkmark.circle")
                }
            }
            // Away: change the absence that is running. A second booking would
            // end it.
            if person.status == "present" {
                Button { state.form = .new(person) } label: { Label("Set status…", systemImage: "calendar.badge.plus") }
            } else {
                Button { state.form = .running(person) } label: { Label("Edit status…", systemImage: "pencil") }
            }
        }
        .disabled(store.saving.contains(person.id))
    }
}

extension View {
    /// The question and the form the actions above can open.
    func soldierActions(_ state: SoldierActionState, store: RosterStore) -> some View {
        modifier(SoldierActionPresenter(state: state, store: store))
    }
}

private struct SoldierActionPresenter: ViewModifier {
    @Bindable var state: SoldierActionState
    let store: RosterStore

    func body(content: Content) -> some View {
        content
            .alert(state.ending.map { "Mark \(personLabel($0.person)) present?" } ?? "",
                   isPresented: Binding(get: { state.ending != nil }, set: { if !$0 { state.ending = nil } }),
                   presenting: state.ending) { prompt in
                Button("End \(absenceNoun(prompt.person.status)) and mark present", role: .destructive) {
                    store.endAbsence(prompt)
                }
                Button("Cancel", role: .cancel) {}
            } message: { prompt in
                Text(endAbsenceQuestion(prompt.person))
            }
            .sheet(item: $state.form) { StatusSheet(store: store, target: $0) }
    }
}

/// What marking somebody present would end, for the question before it.
func endAbsenceQuestion(_ p: Person) -> String {
    let range = absenceRange(from: p.fromDate, to: p.toDate)
    let what = [statusLabel(p.status), p.notes, range].filter { !$0.isEmpty }.joined(separator: ", ")
    return "\(what).\n\nThis ends it now. It can't be undone."
}

/// "leave", "TDY", "absence": the status as a noun in a sentence.
func absenceNoun(_ status: String) -> String {
    switch status {
    case "leave", "pass": return status
    case "tdy", "ftr": return status.uppercased()
    default: return "absence"
    }
}
