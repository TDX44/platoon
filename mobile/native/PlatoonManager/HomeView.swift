import PlatoonCore
import SwiftUI

/// Today's accountability for the unit you lead, and every unit below it: which
/// one is short, and the way into its roster.
struct HomeView: View {
    @Environment(SessionModel.self) private var session
    let me: Me
    let topId: Int
    let open: (Route) -> Void
    let start: (RosterTask) -> Void
    /// Whether a full accountability check covers the top unit.
    @State private var checks: ChecksModel?

    private struct Node: Identifiable {
        let unit: OrgUnit
        let depth: Int
        var id: Int { unit.id }
    }

    /// Everything below the top unit, depth first, children in name order. The
    /// top unit is the status card.
    private func nodes(_ tree: UnitTree) -> [Node] {
        var out: [Node] = []
        func walk(_ id: Int, _ depth: Int) {
            for child in tree.unitChildren(id) {
                out.append(Node(unit: child, depth: depth))
                walk(child.id, depth + 1)
            }
        }
        walk(topId, 0)
        return out
    }

    /// An empty unit says "0 personnel": "0 / 0" reads as a unit that is short.
    private func counts(_ id: Int, _ tree: UnitTree) -> UnitCardCounts {
        let n = tree.unitHeadcount(id)
        return n == 0 ? .headcount(0) : unitCardCounts(headcount: n, today: session.todayCounts(id))
    }

    var body: some View {
        let tree = session.unitTree
        let top = tree.unitById(topId)
        List {
            if let error = session.unitsError {
                StaleSection(message: error, since: session.unitsLoadedAt) { await session.refreshUnits() }
            }
            if let check = checks?.current {
                Section { CheckBanner(check: check, unitId: topId) { open(.fullAccountability(unitId: topId)) } }
            }
            Section {
                StatusCard(day: session.dutyDay.label(for: session.today),
                           status: homeStatus(headcount: tree.unitHeadcount(topId), today: session.todayCounts(topId)),
                           openRoster: { open(.unit(topId)) }, startFormation: { start(.formation(unitId: topId)) },
                           fullAccountability: checks?.list.value != nil && checks?.current == nil
                               ? { open(.fullAccountability(unitId: topId)) } : nil)
            }
            Section("Units") {
                ForEach(nodes(tree)) { node in
                    NavigationLink(value: Route.unit(node.id)) {
                        UnitRow(unit: node.unit, depth: node.depth, counts: counts(node.id, tree))
                    }
                    .accessibilityIdentifier("unit-\(node.id)")
                }
            }
        }
        .listStyle(.insetGrouped)
        .unitTitle(top?.name ?? (me.unitName.isEmpty ? "Home" : me.unitName))
        .noticeBar(session.notices)
        .toolbar {
            ToolbarItem(placement: .topBarTrailing) {
                UnitMenu(unitId: topId, onRoster: false, hasPeople: tree.unitHeadcount(topId) > 0, open: open, start: start)
            }
        }
        .refreshable { await Task { await session.refreshUnits() }.value }
        // The units are loaded on every return to this screen; the check goes with them.
        .task(id: session.unitsLoadedAt) {
            if checks == nil { checks = ChecksModel(session: session, unitId: topId) }
            await checks?.reload()
        }
    }
}

/// `homeStatusHtml()`: the day, how many are accounted for, and the ways to
/// start.
private struct StatusCard: View {
    let day: String
    let status: HomeStatus
    let openRoster: () -> Void
    let startFormation: () -> Void
    /// Nil while a check is open (the banner above is the way in) or unknown.
    let fullAccountability: (() -> Void)?

    var body: some View {
        VStack(alignment: .leading, spacing: 12) {
            Text(day).font(.subheadline).foregroundStyle(.secondary)
            switch status {
            case .empty:
                Text("No one on the roster yet").font(.title2.bold())
                Text("Add your people at app.platoonmanager.com on a computer to start taking accountability.")
                    .font(.subheadline).foregroundStyle(.secondary)
            case .headcount(let n):
                Text("\(n) personnel").font(.title.bold())
            case .counts(let accounted, let total, let unaccounted, let percent):
                Text("\(Text("\(accounted)").font(.largeTitle.bold())) of \(total) accounted")
                    .font(.title3)
                    .monospacedDigit()
                AccountedBar(percent: percent, done: unaccounted == 0)
                if unaccounted > 0 {
                    Badge("\(unaccounted) unaccounted", style: "unaccounted")
                } else {
                    Badge("Everyone accounted for", style: "present")
                }
            }
            VStack(spacing: 8) {
                Button(status.primaryAction, action: openRoster)
                    .buttonStyle(PrimaryButtonStyle())
                    .accessibilityIdentifier("open-top-unit")
                if status.offersFormation {
                    Button("Formation mode", action: startFormation)
                        .buttonStyle(SecondaryButtonStyle())
                        .accessibilityIdentifier("home-formation")
                }
                if status != .empty, let fullAccountability {
                    Button("Full accountability", action: fullAccountability)
                        .buttonStyle(SecondaryButtonStyle())
                        .accessibilityIdentifier("home-full-accountability")
                }
            }
        }
        .padding(.vertical, 8)
    }
}

/// `orgChartHtml()`'s phone row: kind and name, accounted / total, the
/// unaccounted badge, a thin bar.
private struct UnitRow: View {
    let unit: OrgUnit
    let depth: Int
    let counts: UnitCardCounts
    @Environment(\.dynamicTypeSize) private var typeSize

    var body: some View {
        VStack(alignment: .leading, spacing: 6) {
            let layout = typeSize.isAccessibilitySize
                ? AnyLayout(VStackLayout(alignment: .leading, spacing: 6))
                : AnyLayout(HStackLayout(alignment: .center, spacing: 8))
            layout {
                VStack(alignment: .leading, spacing: 0) {
                    Text(kindLabel(unit.kind)).font(.caption).foregroundStyle(.secondary)
                    Text(unit.name).font(.body.weight(.medium))
                }
                .frame(maxWidth: .infinity, alignment: .leading)
                numbers
            }
            if case .today(_, let total, let unaccounted, let percent) = counts, total > 0 {
                AccountedBar(percent: percent, done: unaccounted == 0)
            }
        }
        .padding(.leading, CGFloat(min(depth, 5)) * (typeSize.isAccessibilitySize ? 8 : 16))
        .padding(.vertical, 2)
        .accessibilityElement(children: .ignore)
        .accessibilityLabel(spoken)
    }

    @ViewBuilder
    private var numbers: some View {
        switch counts {
        case .headcount(let n):
            Text("\(n) personnel").font(.subheadline).foregroundStyle(.secondary).monospacedDigit()
        case .today(let accounted, let total, let unaccounted, _):
            VStack(alignment: typeSize.isAccessibilitySize ? .leading : .trailing, spacing: 4) {
                Text("\(accounted) / \(total)").font(.subheadline.weight(.semibold)).monospacedDigit()
                if unaccounted > 0 { Badge("\(unaccounted) unaccounted", style: "unaccounted") }
            }
        }
    }

    private var spoken: String {
        let who = "\(unit.name), \(kindLabel(unit.kind))"
        switch counts {
        case .headcount(let n):
            return "\(who), \(n) personnel"
        case .today(let accounted, let total, let unaccounted, _):
            return "\(who), \(accounted) of \(total) accounted" + (unaccounted > 0 ? ", \(unaccounted) unaccounted" : "")
        }
    }
}
