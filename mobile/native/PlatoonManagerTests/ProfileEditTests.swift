import PlatoonCore
import XCTest
@testable import PlatoonManager

/// The profile form: what it sends, and what it says when that goes wrong.
final class ProfileEditTests: DemoTestCase {
    private var savedProfile: SoldierProfile?

    private func form(_ last: String) async -> ProfileEditModel {
        let model = ProfileEditModel(store: store, personId: id(last))
        model.onSaved = { [weak self] in self?.savedProfile = $0 }
        await model.start()
        return model
    }

    private func stored(_ last: String, _ key: String) -> String { server.profiles[id(last)]?[key] ?? "" }

    func testNoFormWithoutTheProfile() async {
        server.fault = .offline; server.faultOn = .reads
        let model = await form("Fairmount")
        XCTAssertNil(model.draft)
        XCTAssertNotNil(model.loaded.error)
        let outcome = await model.save()
        XCTAssertEqual(outcome, .notSaved(nil))
        XCTAssertTrue(requests("PUT").isEmpty)
        server.fault = nil
        await model.start()
        XCTAssertNotNil(model.draft)
    }

    func testOnlyWhatChangedIsSent() async {
        let model = await form("Greystone")
        XCTAssertFalse(model.isDirty)
        model.edit("section") { $0["section"] = "Bravo" }
        // Another leader corrects the number meanwhile.
        server.profiles[id("Greystone")]?["phone"] = "(254) 555-0177"
        let outcome = await model.save()
        XCTAssertEqual(outcome, .saved)
        XCTAssertEqual(requests("PUT").map(\.body), [["section": "Bravo"]])
        XCTAssertEqual(stored("Greystone", "phone"), "(254) 555-0177")
        XCTAssertEqual(stored("Greystone", "address"), "12 Placeholder Road, Sampleton")
        XCTAssertEqual(stored("Greystone", "weapons_qual"), "M4 expert, spring range")
        XCTAssertEqual(savedProfile?["phone"], "(254) 555-0177", "the page shows what the server has")
    }

    func testNameAndProfileAreTwoWritesAndTheRosterFollows() async {
        let model = await form("Fairmount")
        model.editIdentity("last") { $0.last = "Fairmount-Hall" }
        model.editIdentity("no_formation") { $0.noFormation = true }
        model.edit("mos") { $0["mos"] = "68w" }
        let outcome = await model.save()
        XCTAssertEqual(outcome, .saved)
        XCTAssertEqual(requests("PUT").map(\.body), [["last": "Fairmount-Hall", "no_formation": "true"], ["mos": "68W"]])
        XCTAssertEqual(shown("Fairmount-Hall").last, "Fairmount-Hall")
        XCTAssertTrue(shown("Fairmount-Hall").noFormation)
        XCTAssertEqual(shown("Fairmount-Hall").status, "present")
    }

    func testRulesAreCheckedBeforeAnythingIsSent() async {
        let model = await form("Fairmount")
        model.edit("email") { $0["email"] = "nope" }
        XCTAssertNil(model.error("email"), "not while it is being typed")
        model.left("email")
        XCTAssertEqual(model.error("email"), "Enter a valid email address.")
        model.edit("dod_id") { $0["dod_id"] = "12" }
        let outcome = await model.save()
        XCTAssertEqual(outcome, .notSaved("email"), "the first one from the top")
        XCTAssertNotNil(model.error("dod_id"))
        XCTAssertTrue(requests("PUT").isEmpty)
    }

    func testTheServersFieldErrorLandsAtTheField() async {
        let model = await form("Fairmount")
        model.editIdentity("last") { $0.last = "Hall" }
        model.edit("mos") { $0["mos"] = "68W" }
        // A rule the server has and this version does not.
        server.profileRefusal = ("mos", "That MOS is retired.")
        let outcome = await model.save()
        XCTAssertEqual(outcome, .notSaved("mos"))
        XCTAssertEqual(model.error("mos"), "Rank and name are saved. The rest is not. That MOS is retired.")
        XCTAssertEqual(model.saveError, "Rank and name are saved. The rest is not. That MOS is retired.")
        XCTAssertTrue(model.saveError!.contains("Rank and name are saved"))
        XCTAssertFalse(model.identity!.isDirty)
        server.profileRefusal = nil
        model.edit("mos") { $0["mos"] = "11C" }
        XCTAssertNil(model.error("mos"))
        let again = await model.save()
        XCTAssertEqual(again, .saved)
        XCTAssertEqual(requests("PUT").filter { !$0.path.hasSuffix("profile") }.count, 1, "the name is not sent twice")
    }

    func testFailuresKeepWhatWasTyped() async {
        for fault in [DemoServer.Fault.offline, .error500, .busy, .rateLimited] {
            let model = await form("Fairmount")
            server.fault = fault
            model.edit("section") { $0["section"] = "Charlie" }
            let outcome = await model.save()
            XCTAssertEqual(outcome, .notSaved(nil), fault.rawValue)
            XCTAssertNotNil(model.saveError)
            XCTAssertEqual(model.draft?["section"], "Charlie")
            XCTAssertEqual(stored("Fairmount", "section"), "Alpha Team")
            server.fault = nil
        }
    }

    func testALostAnswerIsLookedUp() async {
        let model = await form("Fairmount")
        server.fault = .lost
        model.edit("section") { $0["section"] = "Charlie" }
        model.editIdentity("rank") { $0.rank = "SSG" }
        let outcome = await model.save()
        XCTAssertEqual(outcome, .saved, "both had gone through")
        XCTAssertEqual(requests("PUT").count, 2)
        XCTAssertEqual(shown("Fairmount").rank, "SSG")

        server.fault = .badGateway
        model.edit("section") { $0["section"] = "Delta" }
        let second = await model.save()
        XCTAssertEqual(second, .notSaved(nil))
        XCTAssertTrue(model.saveError!.contains("not on the server"))
        XCTAssertEqual(model.draft?["section"], "Delta")

        server.fault = .lost; server.faultOn = .all
        let third = await model.save()
        XCTAssertEqual(third, .notSaved(nil))
        XCTAssertTrue(model.saveError!.contains("can't be loaded to check"))
        XCTAssertFalse(model.saveError!.contains("Not saved"), "nobody knows that")
    }

    func testDiscardingTheOldAddress() async {
        let model = await form("Greystone")
        model.edit("address_city") { $0["address_city"] = "Sampleton" }
        model.edit("address") { $0.discardsOldAddress = true }
        model.edit("weapons_qual") { $0.addWeapon("M4", "2026-03-14") }
        let outcome = await model.save()
        XCTAssertEqual(outcome, .saved)
        XCTAssertEqual(stored("Greystone", "address"), "")
        XCTAssertEqual(stored("Greystone", "weapons_qual"), #"[{"weapon":"M4","date":"2026-03-14"}]"#)
        XCTAssertEqual(stored("Greystone", "clearance"), "Yankee White")
    }

    func testNothingPersonalIsWrittenDown() async {
        let model = await form("Fairmount")
        model.edit("section") { $0["section"] = "Charlie" }
        _ = await model.save()
        let kept = String(describing: session.defaults.dictionaryRepresentation().filter { $0.key.contains("rofile") || "\($0.value)".contains("555-0") })
        XCTAssertEqual(kept, "[:]")
        XCTAssertNil(URLSession.inMemory.configuration.urlCache)
        XCTAssertFalse(session.notices.toast!.text.contains("Charlie"))
    }
}
