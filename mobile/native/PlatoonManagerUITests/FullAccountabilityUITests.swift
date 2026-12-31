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

    // MARK: - From a photo or a list

    private func openQuickMark() {
        tap(app.buttons["check-banner"])
        tapInList(app.buttons["check-quick-mark"])
    }

    /// A text view on iOS 17, a text field later.
    private var nameBox: XCUIElement { app.descendants(matching: .any).matching(identifier: "quick-mark-text").firstMatch }

    private func type(_ names: String) {
        let box = nameBox
        bring(box)
        box.tap()
        box.typeText(names)
    }

    func testAListMarksSettlesAndUndoes() {
        launch("-demo-check")
        openQuickMark()
        type("PV2 Juniper\nThornbury\nK. Lar\nHollowell - not here")
        tap(app.buttons["quick-mark-read"])
        expect("1 marked accounted for")
        expect("Left as Needs help")
        expect("Not marked: 2 to check")
        let one = app.buttons["quick-mark-one-108"]
        tapInList(one)
        expect("SPC Hollowell: accounted.")
        XCTAssertTrue(one.waitForNonExistence(timeout: 5), "settled")
        let undo = app.buttons["quick-mark-undo"]
        for _ in 0..<4 where !undo.exists { app.swipeDown() }
        tapInList(undo)
        expect("Undone")
        tap(app.buttons["quick-mark-done"])
        expect("8 of 24 accounted for")   // Hollowell; Juniper is back to pending
    }

    /// The picker needs no permission, and what is read is the photo on screen.
    func testAPhotoFromTheLibrary() {
        launch("-demo-check")
        openQuickMark()
        tap(app.buttons["quick-mark-library"])
        let photo = app.images.matching(NSPredicate(format: "label BEGINSWITH 'Photo'")).firstMatch
        XCTAssertTrue(photo.waitForExistence(timeout: 20), "the simulator's own photos")
        // The picker is another process: a tap while it slides in is lost.
        let chosen = app.images["quick-mark-photo"]
        for _ in 0..<3 where !chosen.exists {
            Thread.sleep(forTimeInterval: 2)
            if photo.exists { photo.coordinate(withNormalizedOffset: CGVector(dx: 0.5, dy: 0.5)).tap() }
            _ = chosen.waitForExistence(timeout: 10)
        }
        XCTAssertTrue(chosen.exists)
        tap(app.buttons["quick-mark-read"])
        expect("3 marked accounted for")
        tap(app.buttons["quick-mark-done"])
        expect("10 of 24 accounted for")
    }

    func testAReadingThatFailsKeepsTheNames() {
        launch("-demo-check", "-demo-fail", "offline", "-demo-fail-on", "quick")
        openQuickMark()
        type("Juniper")
        tap(app.buttons["quick-mark-read"])
        expect("Nobody was marked.")
        XCTAssertEqual(nameBox.value as? String, "Juniper")
        tap(app.buttons["Cancel"])
        expect("7 of 24 accounted for")
    }

    func testMarksThatFailCanBeSentAgain() {
        launch("-demo-check", "-demo-fail", "500", "-demo-fail-on", "marks")
        openQuickMark()
        type("Juniper")
        tap(app.buttons["quick-mark-read"])
        expect("1 found, not marked yet")
        tap(app.buttons["quick-mark-retry"])
        expect("Something went wrong on the server.")
        XCTAssertTrue(app.buttons["quick-mark-retry"].waitForExistence(timeout: 5))
    }

    func testItIsNotOfferedToEveryAccount() {
        launch("-demo-check", "-demo-no-quick")
        tap(app.buttons["check-banner"])
        XCTAssertTrue(app.buttons["check-formation"].waitForExistence(timeout: 10))
        XCTAssertFalse(app.buttons["check-quick-mark"].exists)
    }

    // MARK: - A unit's own check

    func testASquadStartsItsOwnFromTheCompanys() {
        launch("-demo-check")
        tapInList(app.buttons["unit-3"])
        tap(app.buttons["check-banner"])
        expect("7 of 24 accounted for")
        tapInList(app.buttons["check-start-own"])
        expect("It begins with everyone in 1st Squad pending.")
        tap(app.alerts.buttons["Start"])
        expect("0 of 6 accounted for")
        expect("Also open: Demo Company (Holiday block leave). New marks count on both.")
        app.navigationBars.buttons.firstMatch.tap()
        expect("0 of 6 accounted for")   // the banner is the squad's own now
    }

    func testACheckBelowIsListedBesideStart() {
        launch("-demo-squad-check")
        XCTAssertTrue(app.buttons["home-full-accountability"].waitForExistence(timeout: 10), "no banner for a part of the company")
        XCTAssertFalse(app.buttons["check-banner"].exists)
        tapInList(app.buttons["home-full-accountability"])
        XCTAssertTrue(app.buttons["check-open-303"].waitForExistence(timeout: 10))
        tapInList(app.buttons["check-start"])
        tap(app.alerts.buttons["Start"])
        expect("0 of 24 accounted for")
        expect("Also open: 1st Squad (Barracks fire alarm). New marks count on both.")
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
