import PlatoonCore
import SwiftUI

/// Who has duty on a day. Generating a rotation stays on the website.
struct DutyView: View {
    @Environment(SessionModel.self) private var session
    @State private var model: DutyModel
    @State private var adding = false
    @State private var removing: DutyEntry?
    @State private var problem: String?
    let open: (Route) -> Void

    init(store: RosterStore, open: @escaping (Route) -> Void) {
        _model = State(initialValue: DutyModel(store: store))
        self.open = open
    }

    var body: some View {
        List {
            daySection
            if let problem {
                Section { Label(problem, systemImage: "exclamationmark.triangle.fill").foregroundStyle(Theme.danger) }
            }
            if let entries = model.entries.value {
                if let error = model.entries.error {
                    StaleSection(message: error, since: model.entries.loadedAt) { await model.reload() }
                }
                list(entries)
                Section {
                    Button("Add duty") { adding = true }
                        .buttonStyle(PrimaryButtonStyle())
                        .accessibilityIdentifier("add-duty")
                }
                .listRowBackground(Color.clear)
                .listRowInsets(EdgeInsets())
            } else {
                Section {
                    LoadingOrFailed(loading: "Loading duty roster…", failed: "Can't load the duty roster",
                                    error: model.entries.error, isLoading: model.entries.isLoading) { await model.reload() }
                        .frame(maxWidth: .infinity, minHeight: 200)
                }
                .listRowBackground(Color.clear)
            }
        }
        .listStyle(.insetGrouped)
        .navigationTitle("Duty roster")
        .navigationBarTitleDisplayMode(.inline)
        .noticeBar(session.notices)
        .keepsCurrent(session, isBehind: { model.entries.isBehind(session) }) { await model.reload() }
        .onChange(of: model.day) { problem = nil }
        .sheet(isPresented: $adding) { DutyAddView(model: model) }
        .alert(removing.map { "Remove \($0.name)?" } ?? "",
               isPresented: Binding(get: { removing != nil }, set: { if !$0 { removing = nil } }), presenting: removing) { entry in
            Button("Remove from duty", role: .destructive) { remove(entry) }
            Button("Keep", role: .cancel) {}
        } message: { entry in
            Text("\(entry.dutyType) on \(session.dutyDay.label(for: entry.date)).")
        }
    }

    // MARK: - The day

    private var daySection: some View {
        Section {
            HStack(spacing: 8) {
                step(-1, "chevron.left", "Day before")
                VStack(spacing: 2) {
                    Text(session.dutyDay.label(for: model.day)).font(.headline)
                    if model.day == session.today { Text("Today").font(.subheadline).foregroundStyle(.secondary) }
                }
                .multilineTextAlignment(.center)
                .frame(maxWidth: .infinity)
                .accessibilityElement(children: .combine)
                .accessibilityAddTraits(.isHeader)
                step(1, "chevron.right", "Day after")
            }
            .alignmentGuide(.listRowSeparatorLeading) { _ in 0 }
            DutyDatePicker(title: "Go to", day: model.day) { model.go(to: $0) }
                .accessibilityIdentifier("duty-date")
            if model.day != session.today {
                Button("Back to today") { model.go(to: session.today) }
            }
        }
    }

    private func step(_ days: Int, _ symbol: String, _ label: String) -> some View {
        Button { model.go(to: addDays(model.day, days)) } label: {
            Image(systemName: symbol)
                .font(.body.weight(.semibold))
                .foregroundStyle(Color.accentColor)
                .frame(minWidth: 44, minHeight: 44)
                .contentShape(Rectangle())
        }
        .buttonStyle(.borderless)
        .accessibilityLabel(label)
    }

    // MARK: - Entries

    @ViewBuilder
    private func list(_ entries: [DutyEntry]) -> some View {
        if entries.isEmpty {
            Section { Text("No duty on this day.").foregroundStyle(.secondary) }
        }
        ForEach(types(entries), id: \.self) { type in
            Section(type) {
                ForEach(entries.filter { $0.dutyType == type }) { row($0) }
            }
        }
    }

    /// In the server's order.
    private func types(_ entries: [DutyEntry]) -> [String] {
        entries.reduce(into: []) { if !$0.contains($1.dutyType) { $0.append($1.dutyType) } }
    }

    private func row(_ entry: DutyEntry) -> some View {
        HStack(alignment: .center, spacing: 4) {
            Button { if let id = entry.personId { open(.soldier(id: id, unitId: model.unitId)) } } label: {
                VStack(alignment: .leading, spacing: 4) {
                    Text(entry.name).font(.body.weight(.medium))
                    if let conflict = entry.conflict { AwayWarning(text: "Away: \(conflict.label)") }
                    DetailText([entry.notes])
                }
                .fixedSize(horizontal: false, vertical: true)
                .frame(maxWidth: .infinity, minHeight: 44, alignment: .leading)
                .contentShape(Rectangle())
                .accessibilityElement(children: .combine)
            }
            .buttonStyle(.plain)
            .disabled(entry.personId == nil)
            Button { removing = entry } label: {
                Image(systemName: "trash")
                    .foregroundStyle(Color.secondary)
                    .frame(minWidth: 44, minHeight: 44)
                    .contentShape(Rectangle())
            }
            .buttonStyle(.borderless)
            .disabled(model.saving)
            .accessibilityLabel("Remove \(entry.name) from \(entry.dutyType)")
            .accessibilityIdentifier("remove-duty-\(entry.id)")
        }
    }

    private func remove(_ entry: DutyEntry) {
        problem = nil
        Task {
            switch await model.remove(entry) {
            case .saved, .sessionEnded: break
            case .failed(let message): problem = "\(entry.name) was not removed. \(message)"
            case .unknown(let message): problem = message
            }
        }
    }
}

/// Somebody picked for a day they are away on. It warns; it never blocks.
struct AwayWarning: View {
    let text: String

    var body: some View {
        HStack(alignment: .firstTextBaseline, spacing: 4) {
            Image(systemName: "exclamationmark.triangle.fill").accessibilityHidden(true)
            Text(text).fixedSize(horizontal: false, vertical: true)
        }
        .font(.subheadline.weight(.medium))
        .foregroundStyle(Theme.warning)
    }
}
