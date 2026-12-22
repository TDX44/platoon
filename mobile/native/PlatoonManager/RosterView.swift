import PlatoonCore
import SwiftUI

/// Phase 0 roster: everyone in the signed-in user's unit subtree, in rank
/// order, with today's status and an unaccounted marker. Read-only.
struct RosterView: View {
    @Environment(SessionModel.self) private var session
    let me: Me

    @State private var people: [Person] = []
    @State private var loading = false
    @State private var loadedOnce = false
    @State private var errorMessage: String?

    /// The organization's duty day, never the phone's (`getTodayStr()`).
    private var today: String { DutyDay.today(in: me.timezone) }

    private var unitName: String {
        if let unitId = me.unitId, let unit = session.units.first(where: { $0.id == unitId }) {
            return unit.name
        }
        return me.unitName.isEmpty ? "Roster" : me.unitName
    }

    private var unaccountedCount: Int {
        let day = today
        return people.filter { isUnaccounted($0, today: day) }.count
    }

    var body: some View {
        NavigationStack {
            List {
                if let errorMessage {
                    Section {
                        Label(errorMessage, systemImage: "exclamationmark.triangle.fill")
                            .foregroundStyle(.red)
                    }
                }
                if !people.isEmpty {
                    Section {
                        ForEach(people) { person in
                            PersonRow(person: person, today: today)
                        }
                    } header: {
                        Text(summary)
                    }
                }
            }
            .listStyle(.insetGrouped)
            .navigationTitle(unitName)
            .navigationBarTitleDisplayMode(.large)
            .refreshable { await load() }
            .overlay {
                if people.isEmpty {
                    if loading || !loadedOnce {
                        ProgressView().controlSize(.large)
                    } else if errorMessage == nil {
                        ContentUnavailableView("No one on the roster",
                                               systemImage: "person.3",
                                               description: Text("Add people at app.platoonmanager.com on a computer."))
                    }
                }
            }
            .toolbar {
                ToolbarItem(placement: .topBarTrailing) {
                    // No "open the website" entry: App Review 3.1.1 (the site
                    // in SFSafariViewController shows billing and pricing).
                    Menu {
                        Button(role: .destructive) {
                            Task { await session.signOut() }
                        } label: {
                            Label("Sign out", systemImage: "rectangle.portrait.and.arrow.right")
                        }
                    } label: {
                        Image(systemName: "person.crop.circle")
                            .accessibilityLabel("Account")
                    }
                }
            }
            .task {
                if !loadedOnce { await load() }
            }
        }
    }

    private var summary: String {
        let n = unaccountedCount
        let total = "\(people.count) \(people.count == 1 ? "person" : "people")"
        return n == 0 ? "\(total) · all accounted for" : "\(total) · \(n) unaccounted"
    }

    /// `GET /api/personnel?unit=<id>` (server.py `get_personnel()` reads
    /// `request.args.get('unit')`), the user's own unit and everything below.
    private func load() async {
        guard let unitId = me.unitId else { return }
        loading = true
        defer { loading = false }
        do {
            let rows: [Person] = try await session.api.get(
                "/api/personnel", query: [URLQueryItem(name: "unit", value: String(unitId))])
            people = rows.sorted { rankSort($0, $1) < 0 }
            errorMessage = nil
            loadedOnce = true
        } catch is CancellationError {
            // Left the screen or the refresh was cancelled: not a completed
            // load, so the next appearance loads again.
        } catch {
            // The request completed, with an error.
            loadedOnce = true
            // 401 / 402 / 403-inactive switch screens; the rest show here
            // and keep whatever list was already on screen.
            if let message = await session.absorb(error) {
                errorMessage = message
            }
        }
    }
}

/// One soldier: rank and name, then status. An unaccounted soldier (present,
/// not marked today) gets the red marker the web roster uses.
private struct PersonRow: View {
    let person: Person
    let today: String

    var body: some View {
        HStack(spacing: 12) {
            statusIcon
                .font(.title3)
                .frame(width: 28)
            VStack(alignment: .leading, spacing: 2) {
                Text(name)
                    .font(.body)
                Text(statusText)
                    .font(.subheadline)
                    .foregroundStyle(isUnaccounted(person, today: today) ? Color.red : Color.secondary)
            }
        }
        .accessibilityElement(children: .combine)
    }

    private var name: String {
        person.rank.isEmpty ? lastFirst(person) : "\(person.rank) \(lastFirst(person))"
    }

    private var statusText: String {
        if isUnaccounted(person, today: today) { return "Unaccounted" }
        if isPresentToday(person, today: today) { return "Present" }
        let label = STATUS_LABELS[person.status] ?? person.status.capitalized
        // late / excused are today-to-today; the range is noise there.
        guard !isSameDayState(person), !person.fromDate.isEmpty || !person.toDate.isEmpty else {
            return label
        }
        let range = [person.fromDate, person.toDate].filter { !$0.isEmpty }.joined(separator: " – ")
        return "\(label) · \(range)"
    }

    @ViewBuilder
    private var statusIcon: some View {
        if isUnaccounted(person, today: today) {
            Image(systemName: "exclamationmark.circle.fill").foregroundStyle(.red)
        } else if isPresentToday(person, today: today) {
            Image(systemName: "checkmark.circle.fill").foregroundStyle(.green)
        } else if person.status == "ftr" {
            Image(systemName: "exclamationmark.triangle.fill").foregroundStyle(.orange)
        } else {
            Image(systemName: "clock.fill").foregroundStyle(.secondary)
        }
    }
}
