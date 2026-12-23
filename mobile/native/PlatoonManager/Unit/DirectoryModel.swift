import Foundation
import Observation
import PlatoonCore

/// `GET /api/directory`: everybody in a unit, to look up and to call.
@Observable
@MainActor
final class DirectoryModel {
    let session: SessionModel
    let unitId: Int
    let people = Live<[DirectoryEntry]>()

    init(session: SessionModel, unitId: Int) {
        self.session = session
        self.unitId = unitId
    }

    func reload() async {
        await people.load(session) { [session, unitId] in
            let rows: [DirectoryEntry] = try await session.api.get(
                "/api/directory", query: [URLQueryItem(name: "unit", value: String(unitId))])
            return rows.jsSorted(directorySort)
        }
    }

    func matching(_ term: String) -> [DirectoryEntry] {
        (people.value ?? []).filter { matchesDirectorySearch($0, term) }
    }
}
