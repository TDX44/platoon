import XCTest

/// A full accountability check, started, worked and closed in demo mode.
@MainActor
final class FullAccountabilityUITests: DemoUITestCase {
    func testStartMarkAndClose() {
        launch()
        tap(app.buttons["home-full-accountability"])
        tap(app.buttons["check-start"])
        let title = app.alerts.textFields.firstMatch
        XCTAssertTrue(title.waitForExistence(timeout: 5))
        title.typeText("Severe weather")
        tap(app.alerts.buttons["Start"])
        expect("0 of 24 accounted for")

        // Twice, as a hurried thumb does: the next soldier has slid under it.
        let tick = app.buttons["check-tick-102"]      // 1SG Brandt-Example, at the top
        bring(tick)
        tick.doubleTap()
        expect("1 of 24 accounted for")
        expect("23 pending")

        tapInList(app.buttons["check-formation"])
        tap(app.alerts.buttons["Mark 9"])
        expect("10 of 24 accounted for")

        tap(app.buttons["check-menu"])
        tap(app.buttons["check-menu-close"])
        tap(app.alerts.buttons["Close & report"])
        XCTAssertTrue(app.textViews["report-text"].waitForExistence(timeout: 10), "the server's report")
        XCTAssertTrue(app.buttons["report-copy"].exists)
        app.navigationBars.buttons.firstMatch.tap()
        XCTAssertTrue(app.buttons["check-start"].waitForExistence(timeout: 10), "nothing open any more")
    }

    func testTheRosterBannerLeadsToTheOpenCheck() {
        launch("-demo-check")
        tap(app.buttons["unit-2"])
        tap(app.buttons["check-banner"])
        expect("7 of 24 accounted for")
        tap(app.buttons["check-filter-help"])
        tapInList(row("SPC Thornbury"))
        tap(app.buttons["Phone"])
        expect("Nobody needs help.")
    }

    /// Another leader got there first: said by name, their mark on the sheet,
    /// and what was typed still there.
    func testAnotherLeadersMarkIsSaid() {
        launch("-demo-check", "-demo-fail", "409")
        tap(app.buttons["check-banner"])
        tapInList(row("1SG Brandt-Example"))
        let note = app.descendants(matching: .any)["check-note"].firstMatch
        tap(note)
        note.typeText("At the airport")
        tapInList(app.buttons["Phone"])
        expect("Not saved: pltldr just changed 1SG Brandt-Example to Needs help.")
        expect("Needs a ride")
        if !note.exists { app.swipeUp() }   // below the marks on a small phone
        XCTAssertEqual(note.value as? String, "At the airport")
    }

    /// A note is typed on the phone with one thumb; a dead spot must not eat it.
    func testAFailedMarkKeepsTheNote() {
        launch("-demo-check", "-demo-fail", "offline")
        tap(app.buttons["check-banner"])
        tapInList(row("1SG Brandt-Example"))
        let note = app.descendants(matching: .any)["check-note"].firstMatch
        tap(note)
        note.typeText("At the airport")
        tapInList(app.buttons["Phone"])
        expect("Not saved.")
        XCTAssertEqual(note.value as? String, "At the airport")
        tap(app.buttons["Cancel"])
        tap(app.alerts.buttons["Discard note"])
        tapInList(app.buttons["check-tick-102"])
        expect("1SG Brandt-Example was not marked on the check.")
        XCTAssertTrue(app.buttons["check-tick-102"].exists, "still to do")
    }
}
