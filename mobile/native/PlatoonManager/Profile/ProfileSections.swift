import PlatoonCore
import SwiftUI

/// The profile on the soldier's page: the website's groups, what is filled in,
/// and one line for what is not.
struct ProfileSections: View {
    let profile: Live<SoldierProfile>
    let edit: () -> Void
    let reload: @MainActor () async -> Void
    @Environment(\.dynamicTypeSize) private var typeSize

    var body: some View {
        if let p = profile.value {
            if let error = profile.error {
                StaleSection(message: error, since: profile.loadedAt, retry: reload)
            }
            ForEach(PROFILE_GROUPS) { group in
                let filled = group.fields.filter { !p.text($0.key).isEmpty }
                let missing = group.fields.filter { p.text($0.key).isEmpty }.map(\.label)
                Section(group.title) {
                    ForEach(filled) { row($0, p) }
                    if !missing.isEmpty {
                        Text(filled.isEmpty && group.fields.count == 1 ? "Not recorded" : "Not recorded: \(missing.joined(separator: ", "))")
                            .font(.subheadline).foregroundStyle(.secondary)
                    }
                }
            }
            Section {
                Button(action: edit) { Label("Edit profile…", systemImage: "pencil") }
                    .accessibilityIdentifier("edit-profile-bottom")
            }
        } else {
            Section("Profile") {
                if let error = profile.error, !profile.isLoading {
                    Label(error, systemImage: "wifi.exclamationmark").foregroundStyle(Theme.warning)
                    Button("Try again") { Task { await reload() } }
                } else {
                    HStack(spacing: 8) { ProgressView(); Text("Loading…").foregroundStyle(.secondary) }
                }
            }
        }
    }

    @ViewBuilder
    private func row(_ field: ProfileField, _ p: SoldierProfile) -> some View {
        if PROFILE_PHONE_IDS.contains(field.key) {
            switch phoneUse(p[field.key]) {
            case .dial(let number, let e164):
                VStack(alignment: .leading, spacing: 8) {
                    FieldText(label: field.label, text: number)
                    let layout = typeSize.isAccessibilitySize ? AnyLayout(VStackLayout(spacing: 8)) : AnyLayout(HStackLayout(spacing: 8))
                    layout { PhoneButtons(e164: e164) }
                        .buttonStyle(QuietButtonStyle())
                }
                .alignmentGuide(.listRowSeparatorLeading) { _ in 0 }
                .accessibilityElement(children: .contain)
            case .text(let text): FieldText(label: field.label, text: text)
            case .none: EmptyView()
            }
        } else {
            FieldText(label: field.label, text: p.text(field.key))
        }
    }
}

/// A small label over what is recorded, readable at any text size.
struct FieldText: View {
    let label: String
    let text: String

    var body: some View {
        VStack(alignment: .leading, spacing: 2) {
            Text(label).font(.subheadline).foregroundStyle(.secondary)
            Text(text).textSelection(.enabled).fixedSize(horizontal: false, vertical: true)
        }
        .frame(maxWidth: .infinity, alignment: .leading)
        .accessibilityElement(children: .combine)
    }
}

/// Two small actions inside a row, each a target of its own.
struct QuietButtonStyle: ButtonStyle {
    func makeBody(configuration: Configuration) -> some View {
        configuration.label
            .font(.subheadline.weight(.semibold))
            .foregroundStyle(Color.accentColor)
            .padding(.horizontal, 12)
            .frame(maxWidth: .infinity, minHeight: 44)
            .background(Theme.accentSoft.opacity(configuration.isPressed ? 0.6 : 1), in: RoundedRectangle(cornerRadius: 10))
            .contentShape(Rectangle())
    }
}
