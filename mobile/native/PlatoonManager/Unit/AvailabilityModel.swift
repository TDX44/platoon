import Foundation
import Observation
import PlatoonCore

/// `GET /api/availability`: who is free on a day or a range. The answer on
/// screen is always the answer to the question on screen, or there is none.
@Observable
@MainActor
final class AvailabilityModel {
    let session: SessionModel
    let unitId: Int
    private(set) var question: AvailabilityQuestion
    let answer = Live<Availability>()
    /// Nobody chose the day, so it moves on with the duty day.
    private var followsToday = true

    init(session: SessionModel, unitId: Int) {
        self.session = session
        self.unitId = unitId
        question = AvailabilityQuestion(from: session.today)
    }

    @discardableResult
    func ask(_ new: AvailabilityQuestion) -> Task<Void, Never>? {
        followsToday = new == AvailabilityQuestion(from: session.today)
        guard new != question else { return nil }
        question = new
        answer.clear()
        return Task { await reload() }
    }

    func reload() async {
        if followsToday, question.from != session.today {
            question = AvailabilityQuestion(from: session.today)
            answer.clear()
        }
        let asked = question
        await answer.load(session) { [session, unitId] in
            var query = [URLQueryItem(name: "unit", value: String(unitId)), URLQueryItem(name: "date", value: asked.from)]
            if !asked.to.isEmpty { query.append(URLQueryItem(name: "to", value: asked.to)) }
            let a: Availability = try await session.api.get("/api/availability", query: query)
            // An answer about other days is no answer to this one.
            guard a.date == asked.from, a.to == (asked.to.isEmpty ? asked.from : asked.to) else {
                throw APIError.decoding("the days don't match")
            }
            return a
        }
    }
}
