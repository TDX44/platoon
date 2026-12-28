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
        kind != .scheduled && (person.status == "late" || markPresentPlan(person, today: store.today) == .guarded)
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
        TickButton { actions.markPresent(person.id, in: store) }
            .accessibilityLabel("Mark \(personLabel(person)) present")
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

    private var content: some View {
        VStack(alignment: .leading, spacing: 4) {
            NameText(person)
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

    private func detail(_ parts: [String?]) -> some View { DetailText(parts) }
}

/// The one-tap mark at the end of a row.
struct TickButton: View {
    let action: () -> Void
    /// Where it is on the screen. A box, so that scrolling redraws nothing.
    private final class Spot { var center = CGPoint.zero }
    @State private var spot = Spot()

    var body: some View {
        Button { if DoubleTapGuard.shared.accepts(at: spot.center) { action() } } label: {
            Image(systemName: "checkmark")
                .font(.body.weight(.bold))
                .foregroundStyle(Color.accentColor)
                .padding(8)
                .frame(minWidth: 44, minHeight: 44)
                .background(Theme.accentSoft, in: Circle())
                .contentShape(Rectangle())
        }
        .buttonStyle(.borderless)
        // The symbol alone makes VoiceOver say "selected", as if it were done.
        .accessibilityRemoveTraits(.isSelected)
        .onGeometryChange(for: CGPoint.self) { proxy in
            let frame = proxy.frame(in: .global)
            return CGPoint(x: frame.midX, y: frame.midY)
        } action: { [spot] in spot.center = $0 }
    }
}

/// A row leaves the list as it is ticked and the next one slides under the
/// finger: the second half of a double tap would mark a soldier nobody looked
/// at. The website's rule (`isDoubleTick`): the same spot, within 0.4 s.
@MainActor
final class DoubleTapGuard {
    static let shared = DoubleTapGuard()
    private let uptime: () -> TimeInterval
    private var last: (at: TimeInterval, spot: CGPoint)?

    init(uptime: @escaping () -> TimeInterval = { ProcessInfo.processInfo.systemUptime }) { self.uptime = uptime }

    func accepts(at spot: CGPoint) -> Bool {
        let now = uptime()
        defer { last = (now, spot) }
        guard let last else { return true }
        return now - last.at >= FormationModel.doubleTap || hypot(spot.x - last.spot.x, spot.y - last.spot.y) >= 40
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

/// Side by side, going on to the next line when one is full.
struct WrapLayout: Layout {
    var spacing: CGFloat
    var lineSpacing: CGFloat

    func sizeThatFits(proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) -> CGSize {
        let (points, size) = place(subviews, in: proposal.width ?? .infinity)
        return points.isEmpty ? .zero : size
    }

    func placeSubviews(in bounds: CGRect, proposal: ProposedViewSize, subviews: Subviews, cache: inout ()) {
        for (view, point) in zip(subviews, place(subviews, in: bounds.width).points) {
            view.place(at: CGPoint(x: bounds.minX + point.x, y: bounds.minY + point.y),
                       proposal: ProposedViewSize(width: min(view.sizeThatFits(.unspecified).width, bounds.width), height: nil))
        }
    }

    private func place(_ subviews: Subviews, in width: CGFloat) -> (points: [CGPoint], size: CGSize) {
        var points: [CGPoint] = [], x: CGFloat = 0, y: CGFloat = 0, line: CGFloat = 0, widest: CGFloat = 0
        for view in subviews {
            let size = view.sizeThatFits(.unspecified)
            if x > 0, x + size.width > width { x = 0; y += line + lineSpacing; line = 0 }
            points.append(CGPoint(x: x, y: y))
            x += size.width + spacing
            line = max(line, size.height)
            widest = max(widest, x - spacing)
        }
        return (points, CGSize(width: min(widest, width), height: y + line))
    }
}
