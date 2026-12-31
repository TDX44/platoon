#if DEBUG
import Foundation
import PlatoonCore

// server.py's read_check_list(). Where the real one asks Claude, this looks for
// the last names on the check, line by line. It can't read a photo: any photo is a
// sign-in sheet with the same few names on it.
extension DemoServer {
    static let photographed = "SFC Dunmore\nPV2 Juniper\nPVT Vantage\nSPC Yarrow\nSgt Hollowell - not here\nThornbury\nK. Lar"

    func readList(_ id: Int, _ req: Request) -> Reply {
        guard offersQuickAdd, let i = checks.firstIndex(where: { $0.id == id }) else { return .error(404, "Not found") }
        let body = req.raw.flatMap { try? JSONDecoder().decode(QuickMarkRequest.self, from: $0) } ?? QuickMarkRequest(text: "", image: nil)
        let photo = body.image.isEmpty ? nil : Data(base64Encoded: body.image)
        if (photo?.count ?? 0) > QUICK_MARK_MAX_BYTES { return .error(413, "That is too large to read. Try a smaller photo.") }
        if body.text.unicodeScalars.count > QUICK_MARK_MAX_TEXT { return .error(400, "Keep the list under \(QUICK_MARK_MAX_TEXT) characters.") }
        if !body.image.isEmpty, photo?.starts(with: [0xff, 0xd8]) != true { return .error(400, "That photo could not be read. Send a JPEG.") }
        if body.text.isEmpty && body.image.isEmpty { return .error(400, "Paste a list or add a photo first.") }
        guard checks[i].isOpen else { return Reply(status: 409, json: ["error": "check_closed", "message": "This check is closed."]) }
        if checks[i].entries.isEmpty { return .error(400, "Nobody on this check yet.") }
        if let last = lastQuickAdd, quickCooldown > 0 {
            let wait = quickCooldown - Date().timeIntervalSince(last)
            if wait > 0 {
                return Reply(status: 429, json: ["error": "One moment, still reading the last one."], headers: ["Retry-After": "\(Int(wait) + 1)"])
            }
        }
        lastQuickAdd = Date()
        let lines = ([body.text] + (photo == nil ? [] : [Self.photographed])).joined(separator: "\n").components(separatedBy: .newlines)
        var reply = QuickMarkReply(matched: [])
        for written in lines.map({ $0.trimmingCharacters(in: .whitespaces) }) where !written.isEmpty {
            read(written, checks[i].entries, into: &reply)
        }
        return .model(reply)
    }

    private func read(_ written: String, _ entries: [CheckEntry], into reply: inout QuickMarkReply) {
        let words = Set(written.lowercased().split { !$0.isLetter && $0 != "-" }.map(String.init))
        let who = entries.filter { words.contains($0.last.lowercased()) }.map(\.personId)
        let near = entries.filter { e in words.contains { $0.count >= 3 && e.last.lowercased().hasPrefix($0) } }.map(\.personId)
        if written.lowercased().contains("not here") {
            reply.check.append(QuickMarkLine(written: written, why: "not_accounted", candidates: who))
        } else if who.count == 1 {
            reply.matched.append(QuickMarkMatch(personId: who[0], written: written))
        } else if who.count > 1 {
            reply.check.append(QuickMarkLine(written: written, why: "ambiguous", candidates: who))
        } else {
            reply.check.append(QuickMarkLine(written: written, why: near.isEmpty ? "no_match" : "unsure", candidates: near))
        }
    }
}
#endif
