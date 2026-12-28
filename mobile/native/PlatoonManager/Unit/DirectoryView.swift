import PlatoonCore
import SwiftUI

/// Find somebody, and call or text them. The row opens their page.
struct DirectoryView: View {
    @Environment(SessionModel.self) private var session
    @State private var model: DirectoryModel
    @State private var search = ""
    let open: (Route) -> Void

    init(session: SessionModel, unitId: Int, open: @escaping (Route) -> Void) {
        _model = State(initialValue: DirectoryModel(session: session, unitId: unitId))
        self.open = open
    }

    private var term: String { search.trimmingCharacters(in: .whitespaces) }

    var body: some View {
        let shown = model.matching(term)
        List {
            if let everyone = model.people.value {
                if let error = model.people.error {
                    StaleSection(message: error, since: model.people.loadedAt) { await model.reload() }
                }
                if !shown.isEmpty {
                    Section {
                        ForEach(shown) { p in
                            DirectoryRow(person: p, unitName: session.subUnit(p.unitId, on: model.unitId)) {
                                open(.soldier(id: p.id, unitId: model.unitId))
                            }
                        }
                    } header: {
                        Text(shown.count == everyone.count ? "\(everyone.count) personnel" : "\(shown.count) of \(everyone.count)")
                            .monospacedDigit()
                    }
                }
            }
        }
        .listStyle(.insetGrouped)
        .overlay { placeholder(nobodyShown: shown.isEmpty) }
        .navigationTitle("Directory")
        .navigationBarTitleDisplayMode(.inline)
        .searchable(text: $search, prompt: "Name, rank or MOS")
        .autocorrectionDisabled()
        .noticeBar(session.notices)
        .keepsCurrent(session, isBehind: { model.people.isBehind(session) }) { await model.reload() }
    }

    @ViewBuilder
    private func placeholder(nobodyShown: Bool) -> some View {
        if let everyone = model.people.value {
            if everyone.isEmpty && model.people.error == nil {
                ContentUnavailableView("No one in this unit yet", systemImage: "person.3",
                                       description: Text("Add people at app.platoonmanager.com on a computer."))
            } else if nobodyShown && !everyone.isEmpty {
                ContentUnavailableView.search(text: term)
            }
        } else {
            LoadingOrFailed(loading: "Loading directory…", failed: "Can't load the directory",
                            error: model.people.error, isLoading: model.people.isLoading) { await model.reload() }
        }
    }
}

private struct DirectoryRow: View {
    let person: DirectoryEntry
    let unitName: String?
    let open: () -> Void

    var body: some View {
        let use = phoneUse(person.phone)
        HStack(alignment: .center, spacing: 4) {
            Button(action: open) {
                content(use)
                    .frame(maxWidth: .infinity, minHeight: 44, alignment: .leading)
                    .contentShape(Rectangle())
            }
            .buttonStyle(.plain)
            .accessibilityHint("Opens their page")
            if case .dial(let number, let e164) = use {
                Menu {
                    Section(number) { PhoneButtons(e164: e164) }
                } label: {
                    Image(systemName: "phone.fill")
                        .foregroundStyle(Color.accentColor)
                        .padding(8)
                        .frame(minWidth: 44, minHeight: 44)
                        .background(Theme.accentSoft, in: Circle())
                        .contentShape(Rectangle())
                }
                .buttonStyle(.borderless)
                .accessibilityLabel("Call or text \(personLabel(person))")
                .accessibilityIdentifier("phone-\(person.id)")
            }
        }
        .swipeActions(edge: .trailing, allowsFullSwipe: false) {
            if case .dial(_, let e164) = use {
                PhoneButtons(e164: e164).tint(Color.accentColor)
            }
        }
    }

    private func content(_ use: PhoneUse) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            NameText(person)
            DetailText([unitName, person.mos])
            // The directory does not say who has been marked today, so "Present"
            // would claim more than it knows.
            if person.status != "present" {
                FlowRow {
                    Badge(status: person.status)
                    // "Late until 27DEC" says nothing: it is only ever today.
                    if !person.toDate.isEmpty, person.status != "late", person.status != "excused" { DetailText(["Until \(formatDateShort(person.toDate))"]) }
                }
            }
            if let next = person.next {
                DetailText(["Next: \(statusLabel(next.status)), \(absenceRange(from: next.fromDate, to: next.toDate))"])
            }
            if case .text(let text) = use { DetailText(["Phone: \(text)"]) }
        }
        .accessibilityElement(children: .combine)
    }
}

/// Call and Text for a number the phone rules could resolve. Nothing else in the
/// app builds a tel: or sms: link.
struct PhoneButtons: View {
    let e164: String
    @Environment(\.openURL) private var openURL

    var body: some View {
        Button { open("tel") } label: { Label("Call", systemImage: "phone") }
        Button { open("sms") } label: { Label("Text", systemImage: "message") }
    }

    private func open(_ scheme: String) {
        if let url = URL(string: "\(scheme):\(e164)") { openURL(url) }
    }
}

/// "SGT Boone, Riley", the rank quieter than the name.
struct NameText: View {
    let person: any Ranked
    init(_ person: any Ranked) { self.person = person }

    private var text: Text {
        let name = lastFirst(person)
        return person.rank.isEmpty ? Text(name) : Text("\(Text(person.rank).foregroundStyle(.secondary)) \(name)")
    }

    var body: some View {
        text.font(.body.weight(.medium)).fixedSize(horizontal: false, vertical: true)
    }
}

/// The quiet line under a name: what is not empty, with dots between.
struct DetailText: View {
    let parts: [String?]
    init(_ parts: [String?]) { self.parts = parts }

    var body: some View {
        let text = parts.compactMap { $0 }.filter { !$0.isEmpty }.joined(separator: "\u{00A0}· ")
            .replacingOccurrences(of: " – ", with: "\u{00A0}–\u{00A0}")   // a date range stays on one line
        if !text.isEmpty {
            Text(text).font(.subheadline).foregroundStyle(.secondary)
                .fixedSize(horizontal: false, vertical: true)   // never cut short
        }
    }
}
