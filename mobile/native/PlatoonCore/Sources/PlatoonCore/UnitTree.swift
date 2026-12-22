import Foundation

// The unit-tree helpers from index.html (`unitById`, `unitChildren`, ...),
// over the flat GET /api/units listing. Spec: tests/test_unit_tree_js.py and
// the logic half of tests/test_org_chart_js.py.

/// Today's present / unaccounted, rolled up a unit's subtree.
public struct TodayCounts: Sendable, Hashable {
    public var present: Int
    public var unaccounted: Int
    public init(present: Int, unaccounted: Int) {
        self.present = present; self.unaccounted = unaccounted
    }
}

/// `UNIT_KINDS`.
public let UNIT_KINDS: [String] = ["company", "platoon", "squad", "team", "section", "detachment", "flight", "crew"]

/// `kindLabel(kind)`: first letter upper-cased ("platoon" -> "Platoon").
public func kindLabel(_ kind: String) -> String {
    guard let f = kind.first else { return "" }
    return String(f).uppercased() + kind.dropFirst()
}

/// The user's subtree from GET /api/units, flat with parent pointers.
public struct UnitTree: Sendable, Hashable {
    public var units: [OrgUnit]

    public init(_ units: [OrgUnit]) { self.units = units }

    /// `unitById(id)`.
    public func unitById(_ id: Int?) -> OrgUnit? {
        guard let id else { return nil }
        return units.first { $0.id == id }
    }

    /// `unitBySlug(slug)`.
    public func unitBySlug(_ slug: String) -> OrgUnit? {
        units.first { $0.slug == slug }
    }

    /// `unitChildren(id)`: direct children, sorted by name (`localeCompare`).
    public func unitChildren(_ id: Int) -> [OrgUnit] {
        units.filter { $0.parentId == id }.jsSorted { jsLocaleCompare($0.name, $1.name) }
    }

    /// `unitSubtree(id)`: the id itself, then breadth-first, children in name order.
    public func unitSubtree(_ id: Int) -> [Int] {
        var out = [id]
        var i = 0
        while i < out.count {
            out.append(contentsOf: unitChildren(out[i]).map(\.id))
            i += 1
        }
        return out
    }

    /// `unitHeadcount(id)`: `count` summed over the subtree (missing counts as 0).
    public func unitHeadcount(_ id: Int) -> Int {
        unitSubtree(id).reduce(0) { $0 + (unitById($1)?.count ?? 0) }
    }

    /// `unitTodayCounts(id)`: present / unaccounted over the subtree, or nil
    /// when the unit is unknown or any unit in it carries no `present`.
    public func unitTodayCounts(_ id: Int) -> TodayCounts? {
        let tree = unitSubtree(id).compactMap { unitById($0) }
        if tree.isEmpty || tree.contains(where: { $0.present == nil }) { return nil }
        return tree.reduce(TodayCounts(present: 0, unaccounted: 0)) {
            TodayCounts(present: $0.present + ($1.present ?? 0), unaccounted: $0.unaccounted + ($1.unaccounted ?? 0))
        }
    }

    /// `unitTreeOrder(rootId)`: depth-first position of every unit under
    /// `rootId` (the root is 0, so its HQ is asked first at formation).
    public func unitTreeOrder(_ rootId: Int) -> [Int: Int] {
        var order: [Int: Int] = [:]
        func walk(_ id: Int) {
            order[id] = order.count
            for k in unitChildren(id) { walk(k.id) }
        }
        walk(rootId)
        return order
    }
}

// MARK: - Home screen numbers (the logic of orgChartHtml / homeStatusHtml)

/// What one org-chart card shows (`orgChartHtml`'s `counts`).
public enum UnitCardCounts: Sendable, Hashable {
    /// No counts from the server: "N personnel".
    case headcount(Int)
    /// "accounted / total accounted", an "N unaccounted" badge when
    /// `unaccounted > 0`, and a bar of `percent` (only drawn when total > 0).
    case today(accounted: Int, total: Int, unaccounted: Int, percent: Int)
}

/// `orgChartHtml`'s card numbers: accounted = headcount - unaccounted
/// (floored at 0), never the present count, so the card agrees with the roster.
public func unitCardCounts(headcount n: Int, today: TodayCounts?) -> UnitCardCounts {
    guard let t = today else { return .headcount(n) }
    let unacc = t.unaccounted
    let acc = max(0, n - unacc)
    let pct = n != 0 ? jsRound(Double(acc) * 100 / Double(n)) : 0
    return .today(accounted: acc, total: n, unaccounted: unacc, percent: pct)
}

/// What the home status card shows (`homeStatusHtml`).
public enum HomeStatus: Sendable, Hashable {
    /// "No one on the roster yet": only Open roster is offered.
    case empty
    /// No counts from the server: "N personnel", primary action "Open roster".
    case headcount(Int)
    /// "accounted of total accounted", bar at `percent`, a badge
    /// ("N unaccounted" or "Everyone accounted for"); the primary action is
    /// "Take accountability" while anyone is unaccounted, else "Open roster".
    case counts(accounted: Int, total: Int, unaccounted: Int, percent: Int)

    /// The primary button's label.
    public var primaryAction: String {
        if case let .counts(_, _, unaccounted, _) = self, unaccounted > 0 { return "Take accountability" }
        return "Open roster"
    }

    /// Formation mode and Quick add are offered unless the roster is empty.
    public var offersFormation: Bool { self != .empty }
}

/// `homeStatusHtml(top, n, today, dayLabel)`'s numbers. `n` is the subtree
/// headcount, `today` is `unitTodayCounts()`; the unaccounted count is clamped
/// to 0...n.
public func homeStatus(headcount: Int, today: TodayCounts?) -> HomeStatus {
    let n = max(0, headcount)
    if n == 0 { return .empty }
    guard let t = today else { return .headcount(n) }
    let unacc = min(n, max(0, t.unaccounted))
    let acc = n - unacc
    return .counts(accounted: acc, total: n, unaccounted: unacc, percent: jsRound(Double(acc) * 100 / Double(n)))
}

/// `Math.round`: halves round up (towards +infinity).
func jsRound(_ x: Double) -> Int { Int((x + 0.5).rounded(.down)) }
