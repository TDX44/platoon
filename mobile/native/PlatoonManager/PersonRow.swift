import PlatoonCore
import SwiftUI

/// One soldier on the roster. The name opens their page; the tick and the menu
/// are their own 44pt targets, so neither can be hit for the other.
struct PersonRow: View {
    enum Kind { case unaccounted, present, away, scheduled }

    let person: Person
    let kind: Kind
    /// The soldier's sub-unit, when the roster covers more than one unit.
    let unitName: String?
    let store: RosterStore
    let actions: SoldierActionState
    let open: () -> Void
    @Environment(\.dynamicTypeSize) private var typeSize

    private var saving: Bool { store.saving.contains(person.id) }
    /// The tick is for soldiers who may simply have walked up: not here yet, or
    /// late. Anybody else is on an absence, and ending that is in the menu.
    private var showsTick: Bool {
        guard kind != .scheduled else { return false }
        let plan = markPresentPlan(person, today: store.today)
        return plan == .guarded || plan == .arrived
    }

    var body: some View {
        // At the accessibility sizes the name needs the whole width.
        let layout = typeSize.isAccessibilitySize
            ? AnyLayout(VStackLayout(alignment: .leading, spacing: 8))
            : AnyLayout(HStackLayout(alignment: .center, spacing: 4))
        layout {
            Button(action: open) {
                content
                    .frame(maxWidth: .infinity, minHeight: 44, alignment: .leading)
                    .contentShape(Rectangle())
            }
            .buttonStyle(.plain)
            .accessibilityHint("Opens their page")
            HStack(spacing: 4) {
                if saving {
                    ProgressView().frame(width: 44, height: 44).accessibilityLabel("Saving")
                } else if showsTick {
                    tick
                }
                menu
            }
        }
        .contextMenu { SoldierActionButtons(person: person, store: store, state: actions) }
        .swipeActions(edge: .leading, allowsFullSwipe: true) {
            if kind == .present {
                Button { store.unmarkPresent(person.id) } label: { Label("Unmark", systemImage: "arrow.uturn.backward") }
                    .tint(.gray)
            } else if kind != .scheduled {
                Button { actions.markPresent(person.id, in: store) } label: { Label("Present", systemImage: "checkmark") }
                    .tint(Color.accentColor)
            }
        }
        .swipeActions(edge: .trailing, allowsFullSwipe: false) {
            Button {
                actions.form = person.status == "present" ? .new(person) : .running(person)
            } label: {
                Label(person.status == "present" ? "Set status" : "Edit status", systemImage: "calendar")
            }
            .tint(.indigo)
        }
    }

    private var tick: some View {
        Button { actions.markPresent(person.id, in: store) } label: {
            Image(systemName: "checkmark")
                .font(.body.weight(.bold))
                .foregroundStyle(Color.accentColor)
                .padding(8)
                .frame(minWidth: 44, minHeight: 44)
                .background(Theme.accentSoft, in: Circle())
                .contentShape(Rectangle())
        }
        .buttonStyle(.borderless)
        .accessibilityLabel("Mark \(personLabel(person)) present")
        // The symbol alone makes VoiceOver say "selected", as if it were done.
        .accessibilityRemoveTraits(.isSelected)
        .accessibilityIdentifier("tick-\(person.id)")
    }

    private var menu: some View {
        Menu {
            SoldierActionButtons(person: person, store: store, state: actions)
            Button(action: open) { Label("View soldier", systemImage: "person") }
        } label: {
            Image(systemName: "ellipsis")
                .font(.body.weight(.semibold))
                .foregroundStyle(Color.secondary)
                .frame(minWidth: 44, minHeight: 44)
                .contentShape(Rectangle())
        }
        .buttonStyle(.borderless)
        .accessibilityLabel("Actions for \(personLabel(person))")
        .accessibilityIdentifier("menu-\(person.id)")
    }

    private var nameText: Text {
        if person.rank.isEmpty { return Text(lastFirst(person)) }
        return Text("\(Text(person.rank).foregroundStyle(.secondary)) \(lastFirst(person))")
    }

    private var content: some View {
        VStack(alignment: .leading, spacing: 4) {
            nameText.font(.body.weight(.medium)).fixedSize(horizontal: false, vertical: true)
            switch kind {
            case .unaccounted, .present:
                detail([unitName, person.noFormation ? "Doesn't attend formation" : nil])
            case .away:
                away
            case .scheduled:
                scheduled
            }
        }
        .accessibilityElement(children: .combine)
        .accessibilityValue(kind == .unaccounted ? "Unaccounted" : kind == .present ? "Present" : "")
    }

    private var away: some View {
        let d = awayDetail(person, today: store.today)
        return VStack(alignment: .leading, spacing: 4) {
            FlowRow {
                Badge(status: person.status)
                if d.returningToday { Badge("Returning today", style: "scheduled") }
            }
            detail([d.notes, d.range, unitName])
        }
    }

    private var scheduled: some View {
        VStack(alignment: .leading, spacing: 4) {
            FlowRow {
                Badge("\(person.upcomingEvents.count) scheduled", style: "scheduled")
                // The web prints "Now: Present" even for a soldier nobody has
                // seen today. Here it says what the rest of the roster says.
                Text("Now: \(isUnaccounted(person, today: store.today) ? "Unaccounted" : statusLabel(person.status))")
                    .font(.subheadline).foregroundStyle(.secondary)
            }
            ForEach(person.upcomingEvents.sorted { ($0.fromDate, $0.id) < ($1.fromDate, $1.id) }) { event in
                detail([statusLabel(event.status), event.notes, absenceRange(from: event.fromDate, to: event.toDate)])
            }
            detail([unitName])
        }
    }

    @ViewBuilder
    private func detail(_ parts: [String?]) -> some View {
        let text = parts.compactMap { $0 }.filter { !$0.isEmpty }.joined(separator: "\u{00A0}· ")
            .replacingOccurrences(of: " – ", with: "\u{00A0}–\u{00A0}")   // a date range stays on one line
        if !text.isEmpty {
            Text(text).font(.subheadline).foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)   // never cut short
        }
    }
}

/// Side by side when they fit, stacked when they don't.
struct FlowRow<Content: View>: View {
    @ViewBuilder let content: () -> Content

    var body: some View {
        ViewThatFits(in: .horizontal) {
            HStack(spacing: 6) { content() }
            VStack(alignment: .leading, spacing: 4) { content() }
        }
    }
}
