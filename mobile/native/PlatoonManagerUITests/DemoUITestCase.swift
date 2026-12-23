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

    /// The summary card reads as one element.
    func expect(_ text: String, file: StaticString = #filePath, line: UInt = #line) {
        let found = app.descendants(matching: .any).matching(NSPredicate(format: "label CONTAINS %@", text)).firstMatch
        XCTAssertTrue(found.waitForExistence(timeout: 10), "no “\(text)”", file: file, line: line)
    }
}
