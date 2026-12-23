import PlatoonCore
import SwiftUI

/// The two emails an account can ask for, on the organization's clock.
struct NotificationsView: View {
    @Environment(SessionModel.self) private var session
    @Environment(\.dismiss) private var dismiss
    @State private var model: NotificationsModel

    init(session: SessionModel) { _model = State(initialValue: NotificationsModel(session: session)) }

    var body: some View {
        NavigationStack {
            Form {
                if let prefs = model.shown {
                    if let error = model.server.error {
                        StaleSection(message: error, since: model.server.loadedAt) { await model.reload() }
                    }
                    if !prefs.emailEnabled {
                        Section {
                            Label("Email is not set up on this server yet, so nothing is sent.", systemImage: "envelope.badge.shield.half.filled")
                        }
                    } else {
                        form(prefs)
                    }
                }
            }
            .overlay {
                if model.shown == nil {
                    LoadingOrFailed(loading: "Loading…", failed: "Can't load notifications",
                                    error: model.server.error, isLoading: model.server.isLoading) { await model.reload() }
                }
            }
            .navigationTitle("Email notifications")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar { ToolbarItem(placement: .confirmationAction) { Button("Done") { dismiss() } } }
            .task { if model.server.value == nil { await model.reload() } }
            .refreshable { await model.reload() }
            .onChange(of: session.wakes) { Task { await model.reload() } }
        }
        .onAppear { model.isOpen = true }
        .onDisappear { model.isOpen = false }
        .onChange(of: model.saveError) { _, new in
            if let new { UIAccessibility.post(notification: .announcement, argument: new) }
        }
    }

    @ViewBuilder
    private func form(_ prefs: NotificationPrefs) -> some View {
        Section {
            if prefs.email.isEmpty {
                Label("Your account has no email address, so nothing can be sent.", systemImage: "exclamationmark.triangle.fill")
                    .foregroundStyle(Theme.warning)
            } else {
                LabeledContent("Sent to", value: prefs.email)
            }
            LabeledContent("Clock", value: model.clockName)
        } footer: {
            Text("Times are on the organization's clock, not this phone's. Each email is sent at most once a day.")
        }
        if let error = model.saveError {
            Section {
                Label(error, systemImage: "exclamationmark.triangle.fill").foregroundStyle(Theme.danger)
                    .accessibilityIdentifier("save-error")
            }
        }
        email("Accountability not complete", "Email me if anyone in my unit is still unaccounted for by this time.",
              isOn: prefs.accountabilityEnabled, time: prefs.accountabilityTime, timeTitle: "Alert time", id: "accountability",
              turn: { model.change(.init(accountabilityEnabled: $0)) }, move: { model.change(.init(accountabilityTime: $0)) })
        email("Morning digest", "Who is due back today, who leaves today, and who is overdue or FTR.",
              isOn: prefs.digestEnabled, time: prefs.digestTime, timeTitle: "Digest time", id: "digest",
              turn: { model.change(.init(digestEnabled: $0)) }, move: { model.change(.init(digestTime: $0)) })
    }

    private func email(_ title: String, _ about: String, isOn: Bool, time: String, timeTitle: String, id: String,
                       turn: @escaping (Bool) -> Void, move: @escaping (String) -> Void) -> some View {
        Section {
            Toggle(title, isOn: Binding(get: { isOn }, set: { turn($0) }))
                .accessibilityIdentifier("notify-\(id)")
            if isOn {
                DatePicker(timeTitle, selection: Binding(get: { ClockTime.date(time) ?? .distantPast }, set: { move(ClockTime.string($0)) }),
                           displayedComponents: .hourAndMinute)
                    .environment(\.calendar, ClockTime.clockCalendar)
                    .environment(\.timeZone, ClockTime.clockCalendar.timeZone)
                    .accessibilityIdentifier("notify-\(id)-time")
            }
        } footer: {
            Text(about)
        }
    }
}
