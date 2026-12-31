import ImageIO
import PlatoonCore
import UniformTypeIdentifiers
import XCTest
@testable import PlatoonManager

/// Marking from a photo or a list: what is sent, what is marked, and what is said
/// when something goes wrong. The order of events is tests/test_quick_mark_js.py.
final class QuickMarkModelTests: DemoTestCase {
    private var check: CheckModel!
    private var model: QuickMarkModel!

    override func setUp() async throws {
        try await super.setUp()
        server.quickCooldown = 0
        let checks = ChecksModel(session: session, unitId: 1)
        guard case .started(let started) = await checks.start(title: "") else { return XCTFail("not started") }
        check = CheckModel(session: session, checkId: started.id)
        await check.reload()
        model = QuickMarkModel(check: check)
    }

    private var reads: [DemoServer.Request] { requests("POST", "read-list") }
    private var marks: [DemoServer.Request] { requests("POST", "marks") }
    private func stored(_ last: String) -> CheckEntry? { server.checks.last?.entries.first { $0.personId == id(last) } }

    private func read(_ text: String) async {
        model.text = text
        await model.read()?.value
    }

    /// A photo of the given size, with where it was taken written beside it.
    private func photo(_ width: Int = 40, _ height: Int = 30, orientation: Int = 1, alpha: Bool = false) -> Data {
        let context = CGContext(data: nil, width: width, height: height, bitsPerComponent: 8, bytesPerRow: 0, space: CGColorSpace(name: CGColorSpace.sRGB)!,
                                bitmapInfo: CGImageAlphaInfo.premultipliedLast.rawValue)!
        if !alpha {
            context.setFillColor(CGColor(srgbRed: 0.1, green: 0.2, blue: 0.9, alpha: 1))
            context.fill(CGRect(x: 0, y: 0, width: width, height: height))
        }
        let out = NSMutableData()
        let to = CGImageDestinationCreateWithData(out, (alpha ? UTType.png : .jpeg).identifier as CFString, 1, nil)!
        CGImageDestinationAddImage(to, context.makeImage()!, [
            kCGImagePropertyOrientation: orientation,
            kCGImagePropertyGPSDictionary: [kCGImagePropertyGPSLatitude: 31.5, kCGImagePropertyGPSLatitudeRef: "N"],
            kCGImagePropertyTIFFDictionary: [kCGImagePropertyTIFFMake: "Camera", kCGImagePropertyTIFFDateTime: "2026:12:28 06:30:00"],
        ] as CFDictionary)
        CGImageDestinationFinalize(to)
        return out as Data
    }

    private func info(_ data: Data) -> [CFString: Any] {
        CGImageSourceCopyPropertiesAtIndex(CGImageSourceCreateWithData(data as CFData, nil)!, 0, nil) as! [CFString: Any]
    }

    // MARK: - What it marks

    func testItMarksWhoeverItClearlyFoundAndNobodyElse() async throws {
        server.markElsewhere(id("Thornbury"), "help", note: "Needs a ride")
        server.markElsewhere(id("Vantage"), "unreached", note: "Called twice")
        server.markElsewhere(id("Dunmore"), "accounted")
        await check.reload()
        await read("PV2 Juniper\nPVT Vantage\nThornbury\nSFC Dunmore\nHollowell - not here\nNobodyknown\nK. Lar")
        let r = try XCTUnwrap(model.result)
        XCTAssertEqual(r.saved.map(\.last).sorted(), ["Juniper", "Vantage"])
        XCTAssertEqual(r.already, [id("Dunmore")])
        XCTAssertEqual(r.lines.map(\.why), ["not_accounted", "no_match", "unsure"])
        XCTAssertNil(r.problem)
        XCTAssertFalse(model.isSaving)
        XCTAssertEqual(stored("Juniper")?.result, "accounted")
        XCTAssertEqual(stored("Vantage")?.note, "Called twice", "a note stays")
        XCTAssertEqual(stored("Thornbury")?.result, "help", "never replaced by a name on a list")
        XCTAssertEqual(stored("Dunmore")?.markedBy, "pltldr")
        XCTAssertEqual(stored("Hollowell")?.result, "pending")
        XCTAssertEqual(marks.count, 1, "one request for the lot")
        let sent = try JSONDecoder().decode(CheckMarks.self, from: XCTUnwrap(marks.last?.raw)).marks
        XCTAssertEqual(sent.map(\.seenResult), ["pending", "unreached"])
        XCTAssertEqual(Set(sent.map(\.method)), [""])

        // What is left is settled one by one.
        XCTAssertEqual(r.lines[0].candidates, [id("Hollowell")])
        await model.markOne(id("Hollowell"))
        XCTAssertEqual(stored("Hollowell")?.result, "accounted")
        XCTAssertNotNil(session.notices.toast?.undo)
        await model.markOne(id("Hollowell"))
        await model.markOne(id("Thornbury"))
        XCTAssertEqual(marks.count, 2, "accounted for and needs help are left alone")
        XCTAssertEqual(stored("Thornbury")?.result, "help")
    }

    func testUndoPutsBackWhatIsStillMine() async throws {
        server.markElsewhere(id("Vantage"), "unreached", note: "Called twice")
        await check.reload()
        await read("Juniper\nVantage\nYarrow")
        XCTAssertEqual(model.result?.saved.count, 3)
        server.markElsewhere(id("Yarrow"), "help", note: "Needs a ride")
        await check.reload()
        async let first: Void = model.undo()
        async let second: Void = model.undo()   // one tap at a time
        _ = await (first, second)
        XCTAssertEqual(marks.count, 2)
        XCTAssertEqual(model.result?.undone, true)
        XCTAssertEqual(model.result?.undoNote, "1 changed since by another leader was left alone.")
        XCTAssertEqual(stored("Juniper")?.result, "pending")
        XCTAssertEqual(stored("Vantage")?.result, "unreached")
        XCTAssertEqual(stored("Vantage")?.method, "phone", "as it was")
        XCTAssertEqual(stored("Vantage")?.note, "Called twice")
        XCTAssertEqual(stored("Yarrow")?.result, "help")
    }

    /// Same result, another note, and this phone has not loaded it yet.
    func testUndoLeavesAnotherLeadersNoteAndPutsTheRestBack() async throws {
        await read("Juniper\nVantage\nYarrow")
        server.markElsewhere(id("Yarrow"), "accounted", method: "", note: "Landed in Dallas")
        await model.undo()
        XCTAssertEqual(marks.count, 3, "the marks, an undo that was refused, and the rest of it")
        XCTAssertEqual(model.result?.undone, true)
        XCTAssertEqual(model.result?.undoNote, "1 changed since by another leader was left alone.")
        XCTAssertEqual(["Juniper", "Vantage"].map { stored($0)?.result }, ["pending", "pending"])
        XCTAssertEqual(stored("Yarrow")?.result, "accounted")
        XCTAssertEqual(stored("Yarrow")?.note, "Landed in Dallas")
        XCTAssertEqual(stored("Yarrow")?.markedBy, "pltldr")
    }

    func testUndoWithNobodyLeftToPutBackSaysSo() async {
        await read("Juniper\nYarrow")
        server.markElsewhere(id("Juniper"), "accounted", method: "text")
        server.markElsewhere(id("Yarrow"), "accounted", method: "", note: "Landed in Dallas")
        await model.undo()
        XCTAssertEqual(marks.count, 2)
        XCTAssertEqual(model.result?.undone, false)
        XCTAssertEqual(model.result?.undoNote, "Not undone: another leader has changed it since.")
        XCTAssertEqual(stored("Juniper")?.method, "text")
        XCTAssertEqual(stored("Yarrow")?.note, "Landed in Dallas")
    }

    /// Somebody is quicker every time: it goes on as long as there are fewer each time.
    func testUndoGoesOnWhileEveryRefusalLeavesFewer() async {
        await read("Juniper\nVantage\nYarrow\nHollowell\nLarkspur")
        XCTAssertEqual(model.result?.saved.count, 5)
        var quicker = ["Juniper", "Vantage", "Yarrow", "Hollowell"]
        server.onArrival = { [self] in
            guard $0.path.hasSuffix("/marks"), !quicker.isEmpty else { return }
            server.markElsewhere(id(quicker.removeFirst()), "accounted", method: "text")
        }
        await model.undo()
        XCTAssertEqual(marks.count, 6, "the marks, four refusals and the last one")
        XCTAssertEqual(model.result?.undone, true)
        XCTAssertEqual(model.result?.undoNote, "4 changed since by another leader were left alone.")
        XCTAssertEqual(stored("Larkspur")?.result, "pending")
        XCTAssertEqual(stored("Hollowell")?.method, "text")
    }

    /// A refusal that shows nobody changed would be the same again.
    func testUndoStopsWhenARefusalRemovesNobody() async throws {
        await read("Juniper\nYarrow")
        let unchanged = try JSONSerialization.jsonObject(with: JSONEncoder().encode(XCTUnwrap(stored("Juniper"))))
        server.scripted = {
            $0.path.hasSuffix("/marks") ? DemoServer.Reply(status: 409, json: ["error": "mark_changed", "entries": [unchanged]]) : nil
        }
        await model.undo()
        XCTAssertEqual(marks.count, 2, "not sent again")
        XCTAssertEqual(model.result?.undone, false)
        XCTAssertEqual(model.result?.undoNote, "Not everything was undone. Try again.")
        server.scripted = nil
        await model.undo()
        XCTAssertEqual(model.result?.undone, true)
        XCTAssertNil(model.result?.undoNote)
        XCTAssertEqual(stored("Juniper")?.result, "pending")
    }

    /// Five requests, with somebody changed in each of them.
    func testUndoGetsThroughAConflictInEveryRequest() async {
        let everybody = found(15)
        let small = CheckModel(session: session, checkId: check.checkId, batchSize: 3)
        await small.reload()
        model = QuickMarkModel(check: small)
        await read("a long list")
        server.scripted = nil
        XCTAssertEqual(marks.count, 5)
        XCTAssertEqual(model.result?.saved.count, 15)
        let theirs = Set(stride(from: 1, to: 15, by: 3).map { everybody[$0] })
        for p in theirs { server.markElsewhere(p, "accounted", method: "", note: "Landed in Dallas") }
        await model.undo()
        XCTAssertEqual(model.result?.undone, true)
        XCTAssertEqual(model.result?.undoNote, "5 changed since by another leader were left alone.")
        let now = (server.checks.last?.entries ?? []).filter { $0.personId >= 9000 }
        XCTAssertEqual(Set(now.filter { $0.markedBy == "pltldr" && $0.note == "Landed in Dallas" }.map(\.personId)), theirs)
        XCTAssertEqual(now.filter { $0.result == "pending" }.count, 10, "everybody else, whichever request they were in")
    }

    /// More people on the check, all of them found on the next list.
    private func found(_ count: Int) -> [Int] {
        let everybody = (0..<count).map { 9000 + $0 }
        for p in everybody { server.people.append(Person(id: p, rank: "PVT", last: "Extra\(p)", first: "A", unitId: 1)) }
        server.scripted = {
            $0.path.hasSuffix("read-list") ? .model(QuickMarkReply(matched: everybody.map { QuickMarkMatch(personId: $0, written: "x") })) : nil
        }
        return everybody
    }

    /// A first request that was put back is not "changed by another leader".
    func testUndoInTwoRequestsCountsOnlyWhatOthersChanged() async {
        let small = CheckModel(session: session, checkId: check.checkId, batchSize: 2)
        await small.reload()
        model = QuickMarkModel(check: small)
        await read("Juniper\nVantage\nYarrow\nHollowell")
        server.markElsewhere(id("Hollowell"), "accounted", note: "At the gate")
        await model.undo()
        XCTAssertEqual(model.result?.undoNote, "1 changed since by another leader was left alone.")
        XCTAssertEqual(["Juniper", "Vantage", "Yarrow"].map { stored($0)?.result }, ["pending", "pending", "pending"])
        XCTAssertEqual(stored("Hollowell")?.note, "At the gate")
    }

    func testAnUndoWhoseAnswerWasLostIsNotCalledSomebodyElses() async {
        await read("Juniper\nYarrow")
        server.faultOn = .marks
        server.fault = .lost
        server.onArrival = { [server] in if $0.method == "GET" { server.fault = .offline; server.faultOn = .all } }
        await model.undo()
        XCTAssertEqual(model.result?.undone, false)
        server.onArrival = nil
        server.fault = nil
        await model.undo()
        XCTAssertEqual(model.result?.undone, true)
        XCTAssertNil(model.result?.undoNote, "it had been put back all along")
    }

    func testAnUndoThatFailsCanBeTriedAgain() async {
        await read("Juniper")
        server.fault = .offline
        await model.undo()
        XCTAssertEqual(model.result?.undone, false)
        XCTAssertTrue(model.result?.undoNote?.hasPrefix("Not undone: ") == true)
        server.fault = nil
        await model.undo()
        XCTAssertEqual(model.result?.undone, true)
        XCTAssertNil(model.result?.undoNote)
        XCTAssertEqual(stored("Juniper")?.result, "pending")
    }

    /// Marked by somebody else while the list was being read.
    func testWhatAMatchMeansIsDecidedWhenTheAnswerIsBack() async {
        server.beforeReply = { [self] in
            guard $0.path.hasSuffix("read-list") else { return }
            server.markElsewhere(id("Juniper"), "help")
            await check.reload()
        }
        await read("Juniper\nYarrow")
        XCTAssertEqual(model.result?.saved.map(\.last), ["Yarrow"])
        XCTAssertEqual(stored("Juniper")?.result, "help")
    }

    // MARK: - The photo

    func testOnlyThePhotoOnScreenIsSent() async throws {
        let one = photo(40, 30), two = photo(60, 20), three = photo(20, 50)
        await model.pick { one }?.value
        XCTAssertEqual(model.photo.map { info($0)[kCGImagePropertyPixelWidth] as? Int }, 40)
        let gate = Gate()
        let slow = model.pick { await gate.hold(); return two }
        XCTAssertNil(model.photo, "the old one goes at once")
        XCTAssertTrue(model.isPreparing)
        XCTAssertFalse(model.canRead)
        XCTAssertNil(model.read())
        XCTAssertEqual(reads.count, 0)
        await gate.untilReached()
        await model.pick { three }?.value
        gate.open()
        await slow?.value
        XCTAssertFalse(model.isPreparing)
        let shown = try XCTUnwrap(model.photo)
        XCTAssertEqual(info(shown)[kCGImagePropertyPixelWidth] as? Int, 20, "the last one picked, whichever came last")
        await model.read()?.value
        XCTAssertEqual(reads.count, 1)
        XCTAssertEqual(reads[0].body["image"], shown.base64EncodedString(), "the very one on screen")
        XCTAssertFalse(model.result?.saved.isEmpty ?? true)
    }

    func testAPhotoRemovedWhileItIsPreparedStaysGone() async {
        let gate = Gate(), one = photo()
        let slow = model.pick { await gate.hold(); return one }
        await gate.untilReached()
        model.removePhoto()
        XCTAssertFalse(model.isPreparing)
        gate.open()
        await slow?.value
        XCTAssertNil(model.photo)
        XCTAssertNil(model.message)
    }

    func testAPhotoThatCantBeUsedSaysSo() async {
        model.text = "Juniper"
        await model.pick { Data("not a photo".utf8) }?.value
        XCTAssertEqual(model.message, "That file could not be read as a photo.")
        await model.pick { throw URLError(.notConnectedToInternet) }?.value
        XCTAssertTrue(model.message?.contains("iCloud") == true)
        XCTAssertNil(model.photo)
        XCTAssertEqual(model.text, "Juniper")
        XCTAssertTrue(model.canRead, "the names can still go")
    }

    func testThePhotoIsScaledTurnedAndStripped() throws {
        let sent = try XCTUnwrap(QuickMarkPhoto.jpeg(from: photo(3000, 1500, orientation: 6)))
        XCTAssertTrue(sent.starts(with: [0xff, 0xd8]))
        let now = info(sent)
        XCTAssertEqual(now[kCGImagePropertyPixelWidth] as? Int, 1000, "the right way up")
        XCTAssertEqual(now[kCGImagePropertyPixelHeight] as? Int, 2000)
        XCTAssertNil(now[kCGImagePropertyGPSDictionary], "never where it was taken")
        let tiff = now[kCGImagePropertyTIFFDictionary] as? [CFString: Any]
        XCTAssertNil(tiff?[kCGImagePropertyTIFFMake])
        XCTAssertNil(tiff?[kCGImagePropertyTIFFDateTime])
        XCTAssertNotNil(info(photo())[kCGImagePropertyGPSDictionary], "the test's own photo does say")
        // Small ones are not blown up; too large at both sizes is refused here.
        XCTAssertEqual(info(try XCTUnwrap(QuickMarkPhoto.jpeg(from: photo(40, 30))))[kCGImagePropertyPixelWidth] as? Int, 40)
        XCTAssertNil(try QuickMarkPhoto.jpeg(from: photo(), limit: 10))
        XCTAssertThrowsError(try QuickMarkPhoto.jpeg(from: Data()))
    }

    func testATransparentPictureIsOnWhite() throws {
        let sent = try XCTUnwrap(QuickMarkPhoto.jpeg(from: photo(alpha: true)))
        let image = CGImageSourceCreateImageAtIndex(CGImageSourceCreateWithData(sent as CFData, nil)!, 0, nil)!
        var pixel = [UInt8](repeating: 0, count: 4)
        let context = CGContext(data: &pixel, width: 1, height: 1, bitsPerComponent: 8, bytesPerRow: 4, space: CGColorSpace(name: CGColorSpace.sRGB)!,
                                bitmapInfo: CGImageAlphaInfo.noneSkipLast.rawValue)!
        context.draw(image, in: CGRect(x: 0, y: 0, width: 1, height: 1))
        XCTAssertGreaterThan(pixel[0], 250)
    }

    // MARK: - One tap, one request; one tap, one save

    func testNothingToReadIsNotSent() async {
        await read("  \n")
        XCTAssertEqual(model.message, "Add a photo or paste the names first.")
        await read(String(repeating: "x", count: 6001))
        XCTAssertEqual(model.message, "1 character too long. Keep it under 6000.")
        XCTAssertEqual(reads.count, 0)
    }

    func testADoubleTapIsOneReading() async {
        model.text = "Juniper"
        let first = model.read()
        XCTAssertNil(model.read())
        await first?.value
        XCTAssertEqual(reads.count, 1)
        XCTAssertNil(model.read(), "its result is on screen")
    }

    func testAStoppedReadingNeverLandsLater() async {
        let gate = Gate()
        server.beforeReply = { if $0.path.hasSuffix("read-list") { await gate.hold() } }
        model.text = "Juniper"
        let old = model.read()
        await gate.untilReached()
        model.stop()
        XCTAssertFalse(model.isReading)
        XCTAssertEqual(model.message, "Stopped. Nobody was marked.")
        XCTAssertEqual(model.text, "Juniper", "still there to send again")
        server.beforeReply = nil
        model.text = "Yarrow"
        let new = model.read()
        gate.open()
        await old?.value
        XCTAssertTrue(model.isReading || model.result != nil, "the old answer does not end the new reading")
        await new?.value
        XCTAssertEqual(model.result?.saved.map(\.last), ["Yarrow"])
        XCTAssertEqual(stored("Juniper")?.result, "pending")
        XCTAssertEqual(marks.count, 1)
    }

    func testClosingWhileItReadsMarksNobody() async {
        for leaves in [true, false] {
            let gate = Gate()
            server.beforeReply = { if $0.path.hasSuffix("read-list") { await gate.hold() } }
            model = QuickMarkModel(check: check)
            model.text = "Juniper"
            let reading = model.read()
            await gate.untilReached()
            // Closed, or its screen simply gone.
            if leaves { model.close() } else { model = nil }
            gate.open()
            await reading?.value
        }
        XCTAssertEqual(reads.count, 2)
        XCTAssertEqual(marks.count, 0)
        XCTAssertNil(session.notices.toast)
    }

    func testAFailedSaveIsTriedAgainOnce() async {
        server.faultOn = .marks
        server.fault = .offline
        await read("Juniper\nYarrow\nNobodyknown")
        XCTAssertNotNil(model.result?.problem)
        XCTAssertEqual(model.left.count, 2)
        XCTAssertEqual(model.result?.lines.count, 1, "what the list said is not lost")
        XCTAssertEqual(reads.count, 1)
        server.fault = nil
        async let first: Void = model.save()
        async let second: Void = model.save()
        _ = await (first, second)
        XCTAssertEqual(marks.count, 2, "the one that failed, and one for the double tap")
        XCTAssertNil(model.result?.problem)
        XCTAssertEqual(model.result?.saved.count, 2)
        XCTAssertTrue(model.left.isEmpty)
        XCTAssertEqual(model.result?.already, [], "those it marked itself were not already accounted for")
        XCTAssertEqual(reads.count, 1, "and the list was read once")
    }

    func testAnotherLeaderFirstIsSaidAndNotWrittenOver() async {
        server.faultOn = .marks
        server.fault = .conflict   // Juniper is marked "needs help" elsewhere, unseen
        await read("Juniper\nYarrow")
        XCTAssertTrue(model.result?.problem?.hasPrefix("Nobody was marked: pltldr just changed PV2 Juniper to Needs help.") == true)
        XCTAssertEqual(model.left.map(\.last), ["Yarrow"])
        server.fault = nil
        await model.save()
        XCTAssertEqual(model.result?.saved.map(\.last), ["Yarrow"])
        XCTAssertEqual(stored("Juniper")?.result, "help")
    }

    // MARK: - A saved batch is never shown as failed

    func testALostAnswerThatWasSavedIsSaved() async {
        server.faultOn = .marks
        server.fault = .lost
        await read("Juniper\nYarrow")
        XCTAssertNil(model.result?.problem)
        XCTAssertEqual(model.result?.saved.count, 2)
        XCTAssertEqual(marks.count, 1)
        await model.undo()
        XCTAssertEqual(model.result?.undone, true)
    }

    func testWhatNobodyKnowsIsLookedAtBeforeAnythingIsSentAgain() async throws {
        server.faultOn = .marks
        server.fault = .lost
        // Not even the check can be asked.
        server.onArrival = { [server] in if $0.method == "GET" { server.fault = .offline; server.faultOn = .all } }
        await read("Juniper\nYarrow")
        XCTAssertEqual(model.result?.unsure.count, 2)
        XCTAssertNotNil(model.result?.problem)
        await model.save()
        XCTAssertEqual(model.result?.problem, "Still no connection to see who was marked. Try again.")
        XCTAssertEqual(marks.count, 1)
        server.onArrival = nil
        server.fault = nil
        await model.save()
        XCTAssertNil(model.result?.problem)
        XCTAssertEqual(model.result?.saved.count, 2)
        XCTAssertEqual(marks.count, 1, "they were there all along")
        XCTAssertEqual(stored("Juniper")?.result, "accounted")
        await model.undo()
        XCTAssertEqual(stored("Juniper")?.result, "pending")
    }

    /// More than one request takes. The first one's answer is lost and the check can't
    /// be asked, so the second is never sent. What another leader marks meanwhile is theirs.
    private func loseTheFirstOfTwoRequests() async -> (sent: Set<Int>, unsent: [Int]) {
        let everybody = found(510)
        await check.reload()
        server.faultOn = .marks
        server.fault = .lost
        server.onArrival = { [server] in if $0.method == "GET" { server.fault = .offline; server.faultOn = .all } }
        await read("a long list")
        server.scripted = nil
        server.onArrival = nil
        server.fault = nil
        XCTAssertEqual(marks.count, 1)
        return (Set(everybody.prefix(CHECK_MARKS_MAX)), Array(everybody.dropFirst(CHECK_MARKS_MAX)))
    }

    func testOnlyTheRequestThatWasSentIsUnsure() async throws {
        let (sent, unsent) = await loseTheFirstOfTwoRequests()
        XCTAssertEqual(Set(model.result?.unsure.map(\.personId) ?? []), sent)
        let theirs = unsent[0]
        server.markElsewhere(theirs, "accounted", method: "")   // just what this list would have sent
        await check.reload()
        model.settle()
        XCTAssertEqual(model.result?.savedIds, sent)
        XCTAssertEqual(model.result?.already, [theirs], "another leader's, and shown as that")
        XCTAssertEqual(model.left.map(\.personId), Array(unsent.dropFirst()))
        XCTAssertNotNil(model.result?.problem, "the rest can still be sent")

        await model.save()
        XCTAssertNil(model.result?.problem)
        XCTAssertEqual(marks.count, 2)
        let second = try JSONDecoder().decode(CheckMarks.self, from: XCTUnwrap(marks.last?.raw)).marks
        XCTAssertEqual(second.map(\.personId), Array(unsent.dropFirst()))
        XCTAssertEqual(model.result?.saved.count, 509)

        await model.undo()
        XCTAssertEqual(model.result?.undone, true)
        XCTAssertNil(model.result?.undoNote)
        let now = try XCTUnwrap(server.checks.last?.entries)
        XCTAssertEqual(now.first { $0.personId == theirs }?.markedBy, "pltldr", "their mark stands")
        XCTAssertEqual(now.first { $0.personId == theirs }?.result, "accounted")
        XCTAssertEqual(now.filter { $0.personId >= 9000 && $0.result == "pending" }.count, 509)
    }

    /// The same without the 20-second load in between: the retry looks first.
    func testARetrySendsWhatWasNeverSent() async {
        let (_, unsent) = await loseTheFirstOfTwoRequests()
        server.markElsewhere(unsent[0], "accounted", method: "")
        await model.save()
        XCTAssertEqual(marks.count, 2)
        XCTAssertNil(model.result?.problem)
        XCTAssertEqual(model.result?.saved.count, 509)
        XCTAssertEqual(model.result?.savedIds.contains(unsent[0]), false)
        XCTAssertEqual(model.result?.already, [unsent[0]])
    }

    /// The check is loaded every 20 seconds; that settles it too.
    func testTheNextLoadSettlesWhatNobodyKnew() async {
        server.faultOn = .marks
        server.fault = .lost
        server.onArrival = { [server] in if $0.method == "GET" { server.fault = .offline; server.faultOn = .all } }
        await read("Juniper")
        XCTAssertEqual(model.result?.unsure.count, 1)
        server.onArrival = nil
        server.fault = nil
        await check.reload()
        model.settle()
        XCTAssertNil(model.result?.problem)
        XCTAssertEqual(model.result?.saved.map(\.last), ["Juniper"])
    }

    func testTheFirstBatchSavedAndTheSecondNotIsSaidAsThat() async {
        let small = CheckModel(session: session, checkId: check.checkId, batchSize: 2)
        await small.reload()
        model = QuickMarkModel(check: small)
        server.faultOn = .marks
        var sent = 0
        server.onArrival = { [server] in
            guard $0.path.hasSuffix("marks") else { return }
            sent += 1
            server.fault = sent == 2 ? .error500 : nil
        }
        await read("Juniper\nYarrow\nVantage")
        XCTAssertEqual(model.result?.saved.count, 2)
        XCTAssertEqual(model.left.count, 1)
        XCTAssertNotNil(model.result?.problem)
        await model.save()
        XCTAssertEqual(model.result?.saved.count, 3)
        XCTAssertEqual(model.result?.already, [])
        await model.undo()
        XCTAssertEqual(["Juniper", "Yarrow", "Vantage"].map { stored($0)?.result }, ["pending", "pending", "pending"])
    }

    func testClosedWhileItSavesIsSaidOnTheNextScreen() async throws {
        let gate = Gate()
        server.beforeReply = { if $0.path.hasSuffix("marks") { await gate.hold() } }
        model.text = "Juniper\nYarrow"
        let reading = model.read()
        await gate.untilReached()
        XCTAssertTrue(model.isSaving)
        model.close()
        gate.open()
        await reading?.value
        XCTAssertEqual(session.notices.toast?.text, "2 marked accounted for.")
        server.beforeReply = nil
        try XCTUnwrap(session.notices.toast?.undo)()
        for _ in 0..<100 where stored("Juniper")?.result != "pending" { try await Task.sleep(for: .milliseconds(10)) }
        XCTAssertEqual(stored("Juniper")?.result, "pending")
    }

    // MARK: - What the server can answer

    private func expectKept(_ message: String, file: StaticString = #filePath, line: UInt = #line) {
        XCTAssertEqual(model.message, message, file: file, line: line)
        XCTAssertEqual(model.text, "Juniper", "what was typed stays", file: file, line: line)
        XCTAssertNotNil(model.photo, "and the photo", file: file, line: line)
        XCTAssertNil(model.result, file: file, line: line)
        XCTAssertFalse(model.isReading, file: file, line: line)
        XCTAssertEqual(marks.count, 0, file: file, line: line)
    }

    func testEveryFailureKeepsTheListAndIsSentOnce() async {
        server.faultOn = .quick
        let one = photo()
        await model.pick { one }?.value
        let cases: [(DemoServer.Fault, String?)] = [
            (.busy, "Could not reach Claude. Try again, or mark them by hand."), (.offline, nil), (.lost, nil), (.badGateway, nil),
            (.error500, "Something went wrong on the server."),
        ]
        for (n, (fault, says)) in cases.enumerated() {
            server.fault = fault
            await read("Juniper")
            XCTAssertEqual(reads.count, n + 1, "\(fault): never sent again by itself")
            expectKept(says ?? model.message ?? "nothing was said")
            if says == nil { XCTAssertTrue(model.message?.hasSuffix("Nobody was marked.") == true, model.message ?? "") }
            XCTAssertTrue(model.canRead)
        }
        server.fault = nil
        await model.read()?.value
        XCTAssertEqual(model.result?.saved.isEmpty, false)
    }

    private func answer(_ status: Int, _ json: [String: Any]) async {
        server.scripted = { $0.path.hasSuffix("read-list") ? DemoServer.Reply(status: status, json: json) : nil }
        await read("Juniper")
        server.scripted = nil
    }

    func testTheServersOwnRefusals() async {
        let one = photo()
        await model.pick { one }?.value
        await answer(413, [:])
        expectKept("That is too large to read. Try a smaller photo.")
        await answer(400, ["error": "That photo could not be read. Send a JPEG."])
        expectKept("That photo could not be read. Send a JPEG.")
        await answer(503, ["error": "That took too long to read. Try a shorter list, or one page at a time."])
        expectKept("That took too long to read. Try a shorter list, or one page at a time.")
        await answer(200, ["ok": true])
        expectKept("The answer could not be read. Nobody was marked. Try again.")
    }

    func testTheCooldownIsWaitedOut() async throws {
        server.quickCooldown = 1.2
        await read("Nobodyknown")
        model.readAnother()
        XCTAssertEqual(model.text, "")
        await read("Juniper")
        XCTAssertEqual(model.message, "One moment, the last list is still being read.")
        XCTAssertGreaterThan(model.wait, 0)
        XCTAssertNil(model.read())
        XCTAssertEqual(reads.count, 2)
        for _ in 0..<60 where model.wait > 0 { try await Task.sleep(for: .milliseconds(100)) }
        XCTAssertTrue(model.canRead)
        XCTAssertNil(model.message)
        XCTAssertEqual(reads.count, 2, "the leader sends it again, not the app")
        await model.read()?.value
        XCTAssertEqual(model.result?.saved.count, 1)
    }

    func testAClosedCheckAndADeletedOne() async {
        _ = server.closeCheck(check.checkId)
        await read("Juniper")
        XCTAssertEqual(model.message, "This check has been closed. Nothing more can be marked on it.")
        XCTAssertFalse(check.isOpen, "it loaded the check again")
        XCTAssertFalse(model.canRead)
        XCTAssertEqual(model.text, "Juniper")

        _ = server.deleteCheck(check.checkId)
        let gone = CheckModel(session: session, checkId: check.checkId)
        gone.detail.set(CheckDetail(check: CheckSummary(id: check.checkId, unitId: 1), entries: []))
        model = QuickMarkModel(check: gone)
        await read("Juniper")
        XCTAssertEqual(model.message, "This check has been deleted. Nobody was marked.")
        XCTAssertTrue(session.offersQuickAdd, "it is the check that is gone")
        XCTAssertFalse(model.canRead)
    }

    func testAnAccountItIsNoLongerOfferedTo() async {
        XCTAssertTrue(session.offersQuickAdd)
        server.offersQuickAdd = false
        await read("Juniper")
        XCTAssertFalse(session.offersQuickAdd, "the button goes")
        XCTAssertTrue(model.message?.contains("not available for this account") == true)
        XCTAssertFalse(model.canRead)
    }

    /// The server may take 26 seconds; the ordinary wait would cut it off.
    func testItWaitsLongerThanTheServerTakes() async throws {
        let transport = Recorder()
        let api = APIClient(transport: transport, tokenProvider: { _ in "t" })
        struct Empty: Decodable {}
        let _: Empty = try await api.once("/x", body: ["a": "b"], timeout: QuickMarkModel.timeout)
        let _: Empty = try await api.once("/x", body: ["a": "b"])
        XCTAssertEqual(transport.timeouts, [60, 30])
    }

    @MainActor
    private final class Recorder: Transport {
        var timeouts: [TimeInterval] = []
        func reply(to request: URLRequest) async throws -> (Data, URLResponse) {
            timeouts.append(request.timeoutInterval)
            return (Data("{}".utf8), HTTPURLResponse(url: request.url!, statusCode: 200, httpVersion: nil, headerFields: ["Content-Type": "application/json"])!)
        }
    }
}
