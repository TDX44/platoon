#if DEBUG
import Foundation
import PlatoonCore

// server.py's quick_add_absences(). Where the real one asks Claude, this looks
// for a few words: enough to try the screens, and nothing leaves the phone.
extension DemoServer {
    func quickAdd(_ req: Request) -> Reply {
        guard offersQuickAdd else { return .error(404, "Not found") }
        let text = (req.body["text"] ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        if text.isEmpty { return .error(400, "Type what is happening first.") }
        if text.unicodeScalars.count > QUICK_ADD_MAX_TEXT { return .error(400, "Keep it under \(QUICK_ADD_MAX_TEXT) characters.") }
        guard let unit = req.body["unit_id"].flatMap(Int.init), units.contains(where: { $0.id == unit }) else { return .error(404, "Not found") }
        if let last = lastQuickAdd, quickCooldown > 0 {
            let wait = quickCooldown - Date().timeIntervalSince(last)
            if wait > 0 {
                return Reply(status: 429, json: ["error": "One moment, still reading the last one."], headers: ["Retry-After": "\(Int(wait) + 1)"])
            }
        }
        lastQuickAdd = Date()
        let ids = Set(UnitTree(units).unitSubtree(unit))
        let roster = people.filter { ids.contains($0.unitId) }
        if roster.isEmpty { return .error(400, "Nobody on this roster yet.") }
        let sentences = text.components(separatedBy: CharacterSet(charactersIn: ".;\n")).filter { !$0.allSatisfy(\.isWhitespace) }
        return .model(QuickAddReply(proposals: sentences.compactMap { read($0, roster) }))
    }

    private static let words: [(String, String)] = [
        ("leave", "leave"), ("vacation", "leave"), ("pass", "pass"), ("late", "late"), ("appointment", "excused"), ("dental", "excused"),
        ("tdy", "tdy"), ("school", "tdy"), ("course", "tdy"), ("fort", "tdy"), ("camp", "tdy"), ("quarters", "other"),
    ]

    private func read(_ sentence: String, _ roster: [Person]) -> QuickProposal? {
        let lower = sentence.lowercased()
        guard let status = Self.words.first(where: { lower.contains($0.0) })?.1 else { return nil }
        let who = roster.first { lower.contains($0.last.lowercased()) }
        let name = who?.last ?? sentence.split(separator: " ").first.map(String.init) ?? ""
        var from = "", questions: [String] = []
        if lower.contains("today") || status == "late" { from = today }
        if lower.contains("tomorrow") { from = day(1) }
        if let match = lower.range(of: "[0-9]{4}-[0-9]{2}-[0-9]{2}", options: .regularExpression) { from = String(lower[match]) }
        var to = ""
        if !from.isEmpty, let match = lower.range(of: "[0-9]+ (day|week)", options: .regularExpression) {
            let parts = lower[match].split(separator: " ")
            to = addDays(from, (Int(parts[0]) ?? 1) * (parts[1] == "week" ? 7 : 1) - 1)
        }
        if who == nil { questions.append("Nobody called \(name) is on this roster.") }
        if from.isEmpty { questions.append("When does it start?") }
        if to.isEmpty && (status == "leave" || status == "pass") { questions.append("When does it end?") }
        return QuickProposal(personId: who?.id, name: name, status: status, fromDate: from, toDate: to,
                             location: DemoData.locations.first { lower.contains($0.lowercased()) } ?? "",
                             reason: lower.contains("dental") ? "Dental appointment" : "", question: questions.joined(separator: " "))
    }
}
#endif
