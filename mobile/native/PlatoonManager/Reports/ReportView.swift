import PlatoonCore
import SwiftUI

/// Makes a report and gets it out of the app: as text, copied or shared.
struct ReportView: View {
    @Environment(\.dismiss) private var dismiss
    @Environment(SessionModel.self) private var session
    @Environment(\.dynamicTypeSize) private var typeSize
    @Bindable var model: ReportModel
    /// Back to the roster, where the unaccounted come first.
    let goMark: () -> Void

    var body: some View {
        NavigationStack {
            Group {
                switch model.phase {
                case .preparing:
                    ProgressView("Getting the latest roster…")
                        .controlSize(.large)
                        .frame(maxWidth: .infinity, maxHeight: .infinity)
                case .stale(let why): stale(why)
                case .unaccounted(let people): UnaccountedView(people: people, include: model.includeUnaccounted, goMark: goMark)
                case .ready: ready
                }
            }
            .navigationTitle(title)
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button(model.phase == .ready ? "Done" : "Cancel") { dismiss() }.accessibilityIdentifier("report-close")
                }
            }
            .noticeBar(session.notices)
        }
        .task { await model.prepare() }
        .onAppear { session.reports.watchers += 1 }
        .onDisappear { session.reports.watchers -= 1 }
    }

    private var title: String {
        guard model.phase == .ready else { return "Report" }
        return model.options.format == .strength ? "Strength report" : "Detailed report"
    }

    /// Not a report yet: how old it would be comes first.
    private func stale(_ why: String) -> some View {
        ContentUnavailableView {
            Label("The roster can't be refreshed", systemImage: "wifi.exclamationmark")
        } description: {
            if let since = model.oldRosterDate {
                Text("\(why)\n\nThe roster on this phone is from \(oldLabel(since)). Anything changed since would be missing from the report.")
            } else {
                Text("\(why)\n\nThere is no roster on this phone to make a report from.")
            }
        } actions: {
            Button("Try again") { Task { await model.prepare() } }
                .buttonStyle(.borderedProminent).controlSize(.large)
            if let since = model.oldRosterDate {
                Button("Use the roster from \(oldLabel(since))") { model.goOn() }
                    .buttonStyle(.bordered).controlSize(.large)
                    .accessibilityIdentifier("report-use-old")
            }
        }
    }

    /// The time alone would hide that it is yesterday's.
    private func oldLabel(_ date: Date) -> String {
        date.formatted(date: Calendar.current.isDateInToday(date) ? .omitted : .abbreviated, time: .shortened)
    }

    // MARK: - The text

    private var ready: some View {
        ScrollView {
            VStack(alignment: .leading, spacing: 16) {
                Picker("Format", selection: $model.options.format) {
                    Text("Detailed").tag(ReportFormat.detailed)
                    Text("Strength").tag(ReportFormat.strength)
                }
                .pickerStyle(.segmented)
                Toggle("Leave and Pass separate", isOn: $model.options.splitLeavePass)
                    .accessibilityIdentifier("report-split")
                if model.isOld, let asOf = model.asOf {
                    warning("Made from the roster of \(oldLabel(asOf)), which couldn't be refreshed.", button: "Try again")
                } else if model.hasChanged {
                    warning("The roster has changed since this report was made.", button: "Make it again")
                }
                // At the largest sizes the bar would cover the report with it.
                if typeSize.isAccessibilitySize { HistoryStatus(state: model.saved, retry: model.saveAgain) }
                ReportText(text: model.text)
            }
            .padding(16)
        }
        .background(Color(uiColor: .systemGroupedBackground))
        .safeAreaInset(edge: .bottom, spacing: 0) {
            VStack(spacing: 12) {
                if !typeSize.isAccessibilitySize { HistoryStatus(state: model.saved, retry: model.saveAgain) }
                ShareRow(text: model.text, copied: model.copy, shared: model.shared)
            }
            .padding(.horizontal, 16)
            .padding(.vertical, 12)
            .frame(maxWidth: .infinity)
            .background(.bar)
        }
    }

    private func warning(_ text: String, button: String) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            Label(text, systemImage: "exclamationmark.triangle.fill")
                .font(.subheadline)
                .foregroundStyle(Theme.warning)
                .fixedSize(horizontal: false, vertical: true)
            Button(button) { Task { await model.prepare() } }.frame(minHeight: 44)
        }
        .padding(.horizontal, 12).padding(.top, 12)
        .frame(maxWidth: .infinity, alignment: .leading)
        .background(Theme.warningSoft, in: RoundedRectangle(cornerRadius: 8))
    }
}

/// Who the report would list as unaccounted. Closing it chooses neither.
private struct UnaccountedView: View {
    let people: [Person]
    let include: () -> Void
    let goMark: () -> Void

    var body: some View {
        List {
            Section {
                Text("\(people.count) not yet accounted for")
                    .font(.title2.bold())
                    .padding(.vertical, 4)
                    .accessibilityAddTraits(.isHeader)
                ForEach(people) { p in
                    VStack(alignment: .leading, spacing: 4) {
                        Text(p.rank.isEmpty ? lastFirst(p) : "\(p.rank) \(lastFirst(p))")
                        if p.noFormation { Text("Doesn't attend formation").font(.subheadline).foregroundStyle(.secondary) }
                    }
                }
            } footer: {
                Text("You can send the report with them listed as Unaccounted, or mark them first.")
            }
        }
        .listStyle(.insetGrouped)
        .safeAreaInset(edge: .bottom, spacing: 0) {
            VStack(spacing: 8) {
                Button("Go mark them", action: goMark)
                    .buttonStyle(PrimaryButtonStyle())
                    .accessibilityIdentifier("report-go-mark")
                Button("Include as Unaccounted", action: include)
                    .buttonStyle(SecondaryButtonStyle())
                    .accessibilityIdentifier("report-include")
            }
            .dynamicTypeSize(...DynamicTypeSize.accessibility2)
            .padding(.horizontal, 16)
            .padding(.vertical, 12)
            .background(.bar)
        }
    }
}

/// Whether this text is in the report history. Never in the way of copying.
private struct HistoryStatus: View {
    @Environment(\.dynamicTypeSize) private var typeSize
    let state: ReportHistory.State
    let retry: () -> Void

    var body: some View {
        Group {
            switch state {
            case .notSaved: line("Copy or share to save this version to report history.", "clock", .secondary)
            case .saving: line("Saving to report history…", "clock", .secondary)
            case .saved: line("Saved to report history", "checkmark.circle.fill", Theme.done)
            case .failed(let why):
                problem("Not saved to report history. \(why)", button: "Try again")
            case .unsure:
                problem("The connection dropped while saving this to report history. Look there before you save it again.", button: "Save again")
            }
        }
        .font(.subheadline)
        .accessibilityIdentifier("report-saved")
    }

    private func line(_ text: String, _ symbol: String, _ color: Color) -> some View {
        Label { Text(text).foregroundStyle(.secondary) } icon: { Image(systemName: symbol).foregroundStyle(color) }
            .frame(maxWidth: .infinity, alignment: .leading)
    }

    private func problem(_ text: String, button: String) -> some View {
        let layout = typeSize.isAccessibilitySize
            ? AnyLayout(VStackLayout(alignment: .leading, spacing: 8)) : AnyLayout(HStackLayout(spacing: 12))
        return layout {
            Label(text, systemImage: "exclamationmark.triangle.fill")
                .foregroundStyle(Theme.danger)
                .fixedSize(horizontal: false, vertical: true)
                .frame(maxWidth: .infinity, alignment: .leading)
            Button(button, action: retry)
                .font(.subheadline.bold())
                .frame(minHeight: 44)
                .accessibilityIdentifier("report-save-retry")
        }
    }
}
