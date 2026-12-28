import SwiftUI

/// Everything about one unit that is not on the screen itself. The same menu on
/// the roster and on the home screen, so there is one place to look.
struct UnitMenu: View {
    @Environment(SessionModel.self) private var session
    let unitId: Int
    /// The roster has these as buttons too; here they are in reach when the list
    /// is scrolled down or searched. Home has its own.
    let onRoster: Bool
    let hasPeople: Bool
    let open: (Route) -> Void
    let start: (RosterTask) -> Void

    var body: some View {
        Menu {
            if hasPeople {
                Section {
                    if session.offersQuickAdd {
                        Button { start(.quickAdd(unitId: unitId)) } label: { Label("Quick add absence", systemImage: "text.badge.plus") }
                    }
                    if onRoster {
                        Button { start(.formation(unitId: unitId)) } label: { Label("Formation mode", systemImage: "person.fill.checkmark") }
                        Button { start(.report(unitId: unitId)) } label: { Label("Report", systemImage: "doc.text") }
                    }
                }
            }
            Section {
                Button { open(.fullAccountability(unitId: unitId)) } label: { Label("Full accountability", systemImage: "checklist") }
            }
            Section {
                Button { open(.directory(unitId: unitId)) } label: { Label("Directory", systemImage: "person.text.rectangle") }
                Button { open(.availability(unitId: unitId)) } label: { Label("Who\u{2019}s available", systemImage: "calendar") }
                Button { open(.duty(unitId: unitId)) } label: { Label("Duty roster", systemImage: "list.clipboard") }
                Button { open(.history(unitId: unitId)) } label: { Label("Report history", systemImage: "clock.arrow.circlepath") }
            }
        } label: {
            Image(systemName: "ellipsis.circle")
        }
        .accessibilityLabel("Unit menu")
        .accessibilityIdentifier("unit-menu")
    }
}
