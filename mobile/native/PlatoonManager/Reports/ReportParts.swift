import SwiftUI
import UIKit

// What a new report and a saved one have in common: the text, and the two ways
// out of the app.

/// The text in one width, so its columns line up. A line too long for the phone
/// goes on below, indented: cut off at the edge it hid the very numbers the
/// leader reads out. What is copied and shared is the text itself.
struct ReportText: View {
    let text: String

    var body: some View {
        SelectableText(text: text)
            .padding(12)
            .frame(maxWidth: .infinity, alignment: .leading)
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
        view.accessibilityIdentifier = "report-text"
        return view
    }

    func updateUIView(_ view: UITextView, context: Context) {
        // Read so that a text size changed in Settings lays it out again.
        _ = context.environment.dynamicTypeSize
        let size = UIFont.preferredFont(forTextStyle: .subheadline, compatibleWith: UITraitCollection(preferredContentSizeCategory: .large)).pointSize
        let font = UIFontMetrics(forTextStyle: .subheadline).scaledFont(for: .monospacedSystemFont(ofSize: size, weight: .regular))
        guard view.text != text || view.font != font else { return }
        let lines = NSMutableParagraphStyle()
        lines.headIndent = ceil(("  " as NSString).size(withAttributes: [.font: font]).width)
        view.attributedText = NSAttributedString(string: text, attributes: [.font: font, .foregroundColor: UIColor.label, .paragraphStyle: lines])
    }

    func sizeThatFits(_ proposal: ProposedViewSize, uiView: UITextView, context: Context) -> CGSize? {
        _ = context.environment.dynamicTypeSize
        guard let width = proposal.width, width > 0, width.isFinite else { return nil }
        return CGSize(width: width, height: ceil(uiView.sizeThatFits(CGSize(width: width, height: .greatestFiniteMagnitude)).height))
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
