import XCTest

/// A leader's morning, on the demo company: nothing here reaches a server.
/// What a tap does to the data is covered in PlatoonManagerTests; this checks
/// that the screens are wired to it.
@MainActor
final class MorningUITests: XCTestCase {
    private let app = XCUIApplication()

    override func setUp() async throws {
        continueAfterFailure = false
    }

    private func launch(_ arguments: String...) {
        app.launchArguments = ["-demo"] + arguments
        app.launch()
    }

    func testMarkPresentUndoAndBookLeave() {
        launch()
        // Open the unit from home.
        tap(app.buttons["open-top-unit"])
        expect("17 of 24 accounted")

        // Mark present: the count moves and the tick goes.
        let tick = app.buttons["Mark SGT Fairmount present"]
        tap(tick)
        expect("18 of 24 accounted")
        XCTAssertFalse(tick.exists)

        // Undo puts them back.
        tap(app.buttons["undo"])
        expect("17 of 24 accounted")
        XCTAssertTrue(tick.waitForExistence(timeout: 5))

        // Book leave from the soldier's page. No end date is refused, in words.
        tap(row("SGT Fairmount, Quinn"))
        tap(app.buttons["Set status…"])
        tap(app.buttons["Leave"])
        tap(app.buttons["save-status"])
        XCTAssertTrue(app.staticTexts["Leave needs an end date."].waitForExistence(timeout: 5))
        tap(app.buttons["add-end"])
        tap(app.buttons["save-status"])

        // Away now, and accounted for.
        XCTAssertTrue(app.buttons["Edit status…"].waitForExistence(timeout: 5))
        XCTAssertFalse(app.buttons["Set status…"].exists)
        app.navigationBars.buttons.firstMatch.tap()
        expect("18 of 24 accounted")
        XCTAssertFalse(tick.exists)
    }

    /// Two weeks of leave is not one tap from gone.
    func testEndingLeaveAsksFirst() {
        launch()
        tap(app.buttons["open-top-unit"])
        expect("17 of 24 accounted")
        let search = app.searchFields.firstMatch
        // Before iOS 26 the field sits above the list until it is pulled down.
        if !search.exists { app.collectionViews.firstMatch.swipeDown() }
        tap(search)
        search.typeText("Dunmore")
        tap(row("SFC Dunmore, Jordan"))
        tap(app.buttons["Mark present…"])
        let alert = app.alerts["Mark SFC Dunmore present?"]
        XCTAssertTrue(alert.waitForExistence(timeout: 5))
        alert.buttons["Cancel"].tap()
        XCTAssertTrue(app.buttons["Edit status…"].waitForExistence(timeout: 5), "still on leave")
        XCTAssertFalse(app.buttons["Unmark present"].exists)
    }

    /// A refused save says so in the form and keeps what was typed. (The field
    /// losing focus during the save used to wipe the message.)
    func testFailedSaveStaysInTheForm() {
        launch("-demo-roster", "single", "-demo-fail", "500")
        tap(row("SGT Fairmount, Quinn"))
        tap(app.buttons["Set status…"])
        tap(app.buttons["Other"])
        let reason = app.descendants(matching: .any)["reason"].firstMatch   // a text view on iOS 17
        tap(reason)
        reason.typeText("Range detail")
        tap(app.buttons["save-status"])
        expect("Not saved. Something went wrong on the server.")
        XCTAssertEqual(reason.value as? String, "Range detail")
    }

    // MARK: - Helpers

    private func tap(_ element: XCUIElement, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertTrue(element.waitForExistence(timeout: 10), "\(element) is not on screen", file: file, line: line)
        element.tap()
    }

    /// The soldier's row, which says more than the name.
    private func row(_ name: String) -> XCUIElement {
        app.buttons.matching(NSPredicate(format: "label BEGINSWITH %@", name)).firstMatch
    }

    /// The summary card reads as one element.
    private func expect(_ text: String, file: StaticString = #filePath, line: UInt = #line) {
        let found = app.descendants(matching: .any).matching(NSPredicate(format: "label CONTAINS %@", text)).firstMatch
        XCTAssertTrue(found.waitForExistence(timeout: 10), "no “\(text)”", file: file, line: line)
    }
}
