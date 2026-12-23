import SwiftUI

/// The one button of a form, at the thumb, with what went wrong right above it.
struct SaveBar: View {
    let title: String
    let saving: Bool
    let error: String?
    let identifier: String
    var savingTitle = "Saving…"
    var disabled = false
    let save: () -> Void

    var body: some View {
        VStack(spacing: 8) {
            if let error {
                Label(error, systemImage: "exclamationmark.triangle.fill")
                    .font(.subheadline)
                    .foregroundStyle(Theme.danger)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .fixedSize(horizontal: false, vertical: true)
                    .accessibilityIdentifier("save-error")
            }
            Button(action: save) {
                HStack(spacing: 8) {
                    if saving { ProgressView().tint(Theme.onAccent) }
                    Text(saving ? savingTitle : title)
                }
            }
            .buttonStyle(PrimaryButtonStyle())
            .disabled(saving || disabled)
            .accessibilityIdentifier(identifier)
        }
        .padding(.horizontal, 16)
        .padding(.vertical, 12)
        .background(.bar)
        // An error that only appears is one VoiceOver never mentions.
        .onChange(of: error) { _, new in
            if let new { UIAccessibility.post(notification: .announcement, argument: new) }
        }
    }
}
