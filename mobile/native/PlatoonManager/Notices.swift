import Observation
import UIKit

/// What the app says about saves. It belongs to the session, not to a screen:
/// a save can fail after the leader has already gone back to the home screen.
@Observable
@MainActor
final class Notices {
    /// A passing confirmation, with Undo when there is one.
    struct Toast: Identifiable {
        let id = UUID()
        let text: String
        let undo: (@MainActor () -> Void)?
    }

    /// Something that did not happen as asked. It stays until it is dismissed
    /// or the same soldier is saved: a failed mark must not fade away.
    struct Problem: Identifiable, Equatable {
        let id = UUID()
        let personId: Int
        var text: String
    }

    private(set) var toast: Toast?
    private(set) var problems: [Problem] = []

    /// The session it belonged to is over: whatever still ends says nothing.
    private var isRetired = false

    func confirm(_ text: String, undo: (@MainActor () -> Void)? = nil) {
        guard !isRetired else { return }
        toast = Toast(text: text, undo: undo)
        announce(text)
    }

    func clearToast(_ id: UUID) {
        if toast?.id == id { toast = nil }
    }

    func report(_ personId: Int, _ text: String) {
        guard !isRetired else { return }
        problems.removeAll { $0.personId == personId }
        problems.append(Problem(personId: personId, text: text))
        announce(text)
        Haptics.failed()
    }

    /// Rewords a problem in place (still checking -> what the server says).
    func reword(_ personId: Int, _ text: String) {
        guard let i = problems.firstIndex(where: { $0.personId == personId }) else { return }
        problems[i].text = text
        announce(text)
    }

    func resolve(_ personId: Int) { problems.removeAll { $0.personId == personId } }
    func dismissProblems() { problems = [] }

    func clear() {
        toast = nil
        problems = []
    }

    func retire() {
        clear()
        isRetired = true
    }

    private func announce(_ text: String) {
        UIAccessibility.post(notification: .announcement, argument: text)
    }
}

@MainActor
enum Haptics {
    static func marked() { UINotificationFeedbackGenerator().notificationOccurred(.success) }
    /// Every answer at formation, one after another: light, so it is not a buzz.
    static func answered() { UIImpactFeedbackGenerator(style: .light).impactOccurred() }
    static func failed() { UINotificationFeedbackGenerator().notificationOccurred(.error) }
}
