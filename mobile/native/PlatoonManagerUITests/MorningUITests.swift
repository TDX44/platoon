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

    /// Formation, one soldier at a time, to a report on the clipboard.
    func testFormationToACopiedReport() {
        launch()
        tap(app.buttons["home-formation"])
        let present = app.buttons["formation-present"]
        expectCard("SGT Fairmount, Quinn", "1 of 6")
        tap(present)
        expectCard("SPC Greystone, Avery", "2 of 6")

        // Not here: until when, then an answer that takes one tap.
        tap(app.buttons["formation-not-here"])
        tap(app.buttons["formation-leave"])
        tap(app.buttons["formation-today-only"])
        expectCard("PV2 Juniper, Rowan", "3 of 6")
        tap(app.buttons["formation-not-here"])
        tap(app.buttons["formation-late"])
        expectCard("SGT Larkspur, Finley", "4 of 6")

        // Back asks Juniper again, saying what was answered.
        tap(app.buttons["formation-back"])
        expectCard("PV2 Juniper, Rowan", "Now: Late")
        tap(app.buttons["Keep as is"])
        expectCard("SGT Larkspur, Finley", "4 of 6")

        // Everyone else, after a question with the count.
        tap(app.buttons["formation-everyone"])
        let alert = app.alerts["Mark 3 present?"]
        XCTAssertTrue(alert.waitForExistence(timeout: 5))
        alert.buttons["Mark present"].tap()
        expect("Accountability complete")

        // The report names who does not attend formation, and asks.
        tap(app.buttons["formation-report"])
        expect("1 not yet accounted for")
        expect("1SG Brandt-Example, Casey")
        tap(app.buttons["report-include"])
        let text = app.textViews["report-text"]
        XCTAssertTrue(text.waitForExistence(timeout: 10))
        XCTAssertTrue((text.value as? String)?.contains("UNACCOUNTED 1\n1SG   Brandt-Example, Casey") == true)
        expect("Saved to report history")
        tap(app.buttons["report-copy"])
        XCTAssertTrue(app.buttons["Copied"].waitForExistence(timeout: 5))

        // Back to the roster, where the report is in the history.
        tap(app.buttons["report-close"])
        tap(app.buttons["formation-exit"])
        expect("23 of 24 accounted")
        tap(app.buttons["roster-menu"])
        tap(app.buttons["Report history"])
        tap(app.buttons["saved-504"])
        XCTAssertTrue(text.waitForExistence(timeout: 10))
        XCTAssertTrue((text.value as? String)?.contains("LATE 2") == true)
    }

    // MARK: - Helpers

    private func tap(_ element: XCUIElement, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertTrue(element.waitForExistence(timeout: 10), "\(element) is not on screen", file: file, line: line)
        element.tap()
    }

    /// The card is one element that says who, where in the queue, and what the
    /// books have.
    private func expectCard(_ name: String, _ detail: String, file: StaticString = #filePath, line: UInt = #line) {
        let card = app.descendants(matching: .any).matching(
            NSPredicate(format: "identifier == 'formation-card' AND label BEGINSWITH %@ AND label CONTAINS %@", name, detail)).firstMatch
        XCTAssertTrue(card.waitForExistence(timeout: 10), "no card for \(name), \(detail)", file: file, line: line)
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
