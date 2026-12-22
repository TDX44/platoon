import SwiftUI
import UIKit

// What a new report and a saved one have in common: the text, and the two ways
// out of the app.

/// The text with its columns kept: monospaced, never wrapped, scrolled sideways.
struct ReportText: View {
    let text: String

    var body: some View {
        ScrollView(.horizontal) {
            SelectableText(text: text)
                .padding(12)
        }
        .frame(maxWidth: .infinity, alignment: .leading)
        .scrollIndicatorsFlash(onAppear: true)
        .background(Color(uiColor: .secondarySystemGroupedBackground), in: RoundedRectangle(cornerRadius: 12))
    }
}

/// A SwiftUI `Text` only selects as a whole; a leader may want one line of it.
private struct SelectableText: UIViewRepresentable {
    let text: String

    func makeUIView(context: Context) -> UITextView {
        let view = UITextView()
        view.isEditable = false
        view.isScrollEnabled = false
        view.backgroundColor = .clear
        view.textContainerInset = .zero
        view.textContainer.lineFragmentPadding = 0
        view.textContainer.widthTracksTextView = false
        view.textContainer.size = CGSize(width: CGFloat.greatestFiniteMagnitude, height: .greatestFiniteMagnitude)
        view.adjustsFontForContentSizeCategory = true
        view.accessibilityIdentifier = "report-text"
        return view
    }

    func updateUIView(_ view: UITextView, context: Context) {
        let size = UIFont.preferredFont(forTextStyle: .subheadline, compatibleWith: UITraitCollection(preferredContentSizeCategory: .large)).pointSize
        view.font = UIFontMetrics(forTextStyle: .subheadline).scaledFont(for: .monospacedSystemFont(ofSize: size, weight: .regular))
        view.textColor = .label
        if view.text != text { view.text = text }
    }

    func sizeThatFits(_ proposal: ProposedViewSize, uiView: UITextView, context: Context) -> CGSize? {
        // Read so that a text size changed in Settings lays it out again.
        _ = context.environment.dynamicTypeSize
        let fit = uiView.sizeThatFits(CGSize(width: CGFloat.greatestFiniteMagnitude, height: .greatestFiniteMagnitude))
        return CGSize(width: ceil(fit.width), height: ceil(fit.height))
    }
}

/// Copy, which says that it did, and the system's share sheet.
struct ShareRow: View {
    let text: String
    let copied: () -> Void
    var shared: () -> Void = {}
    @State private var copiedText: String?
    @State private var sharing = false

    var body: some View {
        HStack(spacing: 12) {
            Button { sharing = true } label: { Label("Share", systemImage: "square.and.arrow.up") }
                .buttonStyle(SecondaryButtonStyle())
                .accessibilityIdentifier("report-share")
            Button(action: copy) {
                Label(copiedText == text ? "Copied" : "Copy", systemImage: copiedText == text ? "checkmark" : "doc.on.doc")
            }
            .buttonStyle(PrimaryButtonStyle())
            .accessibilityIdentifier("report-copy")
        }
        .lineLimit(1)
        .minimumScaleFactor(0.7)
        .dynamicTypeSize(...DynamicTypeSize.accessibility1)
        .task(id: copiedText) {
            guard copiedText != nil else { return }
            try? await Task.sleep(for: .seconds(3))
            if !Task.isCancelled { copiedText = nil }
        }
        .sheet(isPresented: $sharing) {
            ShareSheet(text: text, shared: shared).presentationDetents([.medium, .large])
        }
    }

    private func copy() {
        copied()
        copiedText = text
        Haptics.marked()
        UIAccessibility.post(notification: .announcement, argument: "Report copied")
    }
}

/// `ShareLink` does not say whether anything was shared, and that is when the
/// report is saved to history.
private struct ShareSheet: UIViewControllerRepresentable {
    let text: String
    let shared: () -> Void

    func makeUIViewController(context: Context) -> UIActivityViewController {
        let sheet = UIActivityViewController(activityItems: [text], applicationActivities: nil)
        sheet.completionWithItemsHandler = { _, completed, _, _ in if completed { shared() } }
        return sheet
    }

    func updateUIViewController(_ sheet: UIActivityViewController, context: Context) {}
}
