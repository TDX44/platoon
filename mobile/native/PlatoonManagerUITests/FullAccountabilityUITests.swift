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

        tap(app.buttons["check-tick-102"])      // 1SG Brandt-Example, at the top
        expect("1 of 24 accounted for")

        tap(app.buttons["check-formation"])
        tap(app.buttons["Mark them accounted for"])
        expect("10 of 24 accounted for")

        tap(app.buttons["check-close"])
        tap(app.buttons["Close and report"])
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
        tap(row("SPC Thornbury"))
        tap(app.buttons["Phone"])
        expect("Nobody needs assistance.")
    }
}
