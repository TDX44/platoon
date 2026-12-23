import XCTest

/// The rest of the week: looking people up, planning, duty, profiles, the
/// emails and quick add.
@MainActor
final class UnitUITests: DemoUITestCase {
    private func openFromMenu(_ item: String) {
        tap(app.buttons["unit-menu"])
        tap(app.buttons[item])
    }

    func testDirectoryToAnEditedProfile() {
        launch()
        openFromMenu("Directory")
        XCTAssertTrue(row("CPT Alderwick, Morgan").waitForExistence(timeout: 10))
        let search = app.searchFields.firstMatch
        if !search.exists { app.collectionViews.firstMatch.swipeDown() }
        tap(search)
        search.typeText("Fairmount")
        expect("1 of 24")
        // The number is a menu away; a DSN would have none.
        XCTAssertTrue(app.buttons["Call or text SGT Fairmount"].waitForExistence(timeout: 5))
        tap(row("SGT Fairmount, Quinn"))

        tap(app.buttons["edit-profile"])
        let last = app.textFields["field-last"]
        tap(last)
        last.typeText("-Hall")
        let mail = app.textFields["field-email"]
        scroll(to: mail)
        tap(mail)
        mail.typeText("@@")
        tap(app.buttons["save-profile"])
        expect("Enter a valid email address.")
        mail.typeText(String(repeating: XCUIKeyboardKey.delete.rawValue, count: 2))
        tap(app.buttons["save-profile"])
        expect("SGT Fairmount-Hall")
        XCTAssertTrue(app.buttons["edit-profile"].waitForExistence(timeout: 10))
        app.navigationBars.buttons.firstMatch.tap()
        XCTAssertTrue(row("SGT Fairmount-Hall, Quinn").waitForExistence(timeout: 10), "the directory has it too")
    }

    /// Closing with something typed asks first.
    func testClosingAChangedProfileAsks() {
        launch("-demo-roster", "single")
        tap(row("SGT Fairmount, Quinn"))
        tap(app.buttons["edit-profile"])
        let last = app.textFields["field-last"]
        tap(last)
        last.typeText("x")
        tap(app.buttons["Cancel"])
        let alert = app.alerts["Discard your changes?"]
        XCTAssertTrue(alert.waitForExistence(timeout: 5))
        alert.buttons["Keep editing"].tap()
        XCTAssertEqual(last.value as? String, "Fairmountx")
    }

    func testAvailabilityAndDuty() {
        launch()
        openFromMenu("Who\u{2019}s available")
        expect("of 24 available")
        tap(app.buttons["Next 7 days"])
        expect("all 7 days")
        app.navigationBars.buttons.firstMatch.tap()

        openFromMenu("Duty roster")
        expect("Away: on leave")
        tap(app.buttons["Day after"])
        XCTAssertTrue(row("SSG Kingsford, Emerson").waitForExistence(timeout: 10))
        scroll(to: app.buttons["add-duty"])
        tap(app.buttons["add-duty"])
        tap(app.buttons["Runner"])
        tap(app.buttons["duty-soldier"])
        let search = app.searchFields.firstMatch
        tap(search)
        search.typeText("Juniper")
        tap(row("PV2 Juniper, Rowan"))
        tap(app.buttons["save-duty"])
        XCTAssertTrue(row("PV2 Juniper, Rowan").waitForExistence(timeout: 10))
        tap(app.buttons["Remove PV2 Juniper, Rowan from Runner"])
        tap(app.alerts.buttons["Remove from duty"])
        XCTAssertTrue(row("PV2 Juniper, Rowan").waitForNonExistence(timeout: 10))
    }

    func testNotifications() {
        launch()
        tap(app.buttons["Account"])
        tap(app.buttons["Email notifications"])
        expect("demo.leader@demo.invalid")
        expect("America/Chicago")
        let digest = app.switches["notify-digest"].firstMatch
        XCTAssertTrue(digest.waitForExistence(timeout: 5))
        digest.switches.firstMatch.exists ? digest.switches.firstMatch.tap() : digest.tap()
        XCTAssertTrue(app.descendants(matching: .any)["notify-digest-time"].firstMatch.waitForExistence(timeout: 5))
    }

    func testQuickAddOneAfterAnother() {
        launch()
        openFromMenu("Quick add absence")
        let text = app.descendants(matching: .any)["quick-text"].firstMatch
        tap(text)
        text.typeText("Fairmount has a pass today for 3 days. Nobodyknown leave tomorrow for 5 days")
        tap(app.buttons["read-it"])
        XCTAssertTrue(app.navigationBars["1 of 2"].waitForExistence(timeout: 10))
        expect("SGT Fairmount, Quinn")
        tap(app.buttons["save-status"])

        // The second is about nobody on the roster, and closing says what is lost.
        XCTAssertTrue(app.navigationBars["2 of 2"].waitForExistence(timeout: 10))
        expect("Nobody called Nobodyknown")
        tap(app.buttons["Close"])
        let alert = app.alerts["1 absence is not saved"]
        XCTAssertTrue(alert.waitForExistence(timeout: 5))
        alert.buttons["Keep going"].tap()
        tap(app.buttons["skip-proposal"])
        expect("1 absence saved, 1 skipped.")
    }

    func testNoTraceOfQuickAddWithoutIt() {
        launch("-demo-no-quick")
        tap(app.buttons["unit-menu"])
        XCTAssertTrue(app.buttons["Directory"].waitForExistence(timeout: 5))
        XCTAssertFalse(app.buttons["Quick add absence"].exists)
    }

    private func scroll(to element: XCUIElement) {
        for _ in 0..<8 where !(element.exists && element.isHittable) { app.swipeUp() }
    }
}
