import XCTest

/// The app in demo mode, and the few ways the tests look at it.
@MainActor
class DemoUITestCase: XCTestCase {
    let app = XCUIApplication()

    override func setUp() async throws {
        continueAfterFailure = false
    }

    func launch(_ arguments: String...) {
        app.launchArguments = ["-demo"] + arguments
        app.launch()
    }

    // MARK: - Helpers

    func tap(_ element: XCUIElement, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertTrue(element.waitForExistence(timeout: 10), "\(element) is not on screen", file: file, line: line)
        element.tap()
    }

    /// Scrolls a row out from under the title bar and the search field, which
    /// float over the list and would take the tap, and taps it.
    func tapInList(_ element: XCUIElement, file: StaticString = #filePath, line: UInt = #line) {
        bring(element, file: file, line: line)
        element.tap()
    }

    func bring(_ element: XCUIElement, file: StaticString = #filePath, line: UInt = #line) {
        // A row below the fold of a small phone does not exist until it is near.
        for _ in 0..<6 where !element.waitForExistence(timeout: 5) { app.swipeUp(velocity: .slow) }
        XCTAssertTrue(element.exists, "\(element) is not on screen", file: file, line: line)
        for _ in 0..<12 {
            let y = element.frame.midY, screen = app.frame.height
            if y > 130, y < screen - 130 { break }
            let from = app.coordinate(withNormalizedOffset: CGVector(dx: 0.5, dy: 0.5))
            from.press(forDuration: 0.05, thenDragTo: from.withOffset(CGVector(dx: 0, dy: y < 130 ? 150 : -150)), withVelocity: .slow, thenHoldForDuration: 0.1)
        }
    }

    /// The card is one element that says who, where in the queue, and what the
    /// books have.
    func expectCard(_ name: String, _ detail: String, file: StaticString = #filePath, line: UInt = #line) {
        let card = app.descendants(matching: .any).matching(
            NSPredicate(format: "identifier == 'formation-card' AND label BEGINSWITH %@ AND label CONTAINS %@", name, detail)).firstMatch
        XCTAssertTrue(card.waitForExistence(timeout: 10), "no card for \(name), \(detail)", file: file, line: line)
    }

    /// The soldier's row, which says more than the name.
    func row(_ name: String) -> XCUIElement {
        app.buttons.matching(NSPredicate(format: "label BEGINSWITH %@", name)).firstMatch
    }

    /// The summary card reads as one element. Case aside: iOS 17 writes section
    /// headers in capitals.
    func expect(_ text: String, file: StaticString = #filePath, line: UInt = #line) {
        let found = app.descendants(matching: .any).matching(NSPredicate(format: "label CONTAINS[c] %@", text)).firstMatch
        XCTAssertTrue(found.waitForExistence(timeout: 10), "no “\(text)”", file: file, line: line)
    }
}
