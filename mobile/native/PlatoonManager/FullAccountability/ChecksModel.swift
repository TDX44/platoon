import Foundation
import Observation
import PlatoonCore

/// `GET /api/checks?unit=`: the open check that covers a unit, if any, and the
/// ones closed before. Also where a check is started.
@Observable
@MainActor
final class ChecksModel {
    enum StartOutcome: Equatable {
        case started(CheckSummary)
        /// Somebody had started one that covers this unit already; it is open now.
        case alreadyOpen(CheckSummary?)
        case failed(String)
        /// No answer came back and the list can't be asked: nobody knows.
        case unknown(String)
        case sessionEnded
    }

    let session: SessionModel
    let unitId: Int
    let list = Live<CheckList>()
    private(set) var starting = false

    init(session: SessionModel, unitId: Int) {
        self.session = session
        self.unitId = unitId
    }

    var current: CheckSummary? { list.value?.current }

    @discardableResult
    func reload() async -> Bool {
        await list.load(session) { [session, unitId] in
            try await session.api.get("/api/checks", query: [URLQueryItem(name: "unit", value: String(unitId))])
        }
    }

    private func fetch() async throws -> CheckList {
        try await session.api.get("/api/checks", query: [URLQueryItem(name: "unit", value: String(unitId))], retrying: false)
    }

    func start(title: String) async -> StartOutcome {
        guard !starting else { return .failed("Still starting the last one.") }
        starting = true
        // Not tied to the screen: leaving it must not cut the write short.
        return await Task { [self] in
            defer { starting = false }
            do {
                let reply: CheckReply = try await session.api.write("POST", "/api/checks",
                                                                     body: CheckStart(unitId: unitId, title: title)).value
                await reload()
                Haptics.marked()
                return .started(reply.check)
            } catch APIError.server(status: 409, _, _) {
                // `check_open`: one covers this unit already. The list has it.
                await reload()
                return .alreadyOpen(current)
            } catch {
                if error is CancellationError || error as? APIError == .outcomeUnknown {
                    // Started or not, the list says.
                    if let now = try? await fetch() {
                        list.set(now)
                        if let open = now.current { return .started(open) }
                        return .failed("The connection dropped and no check was started. Try again.")
                    }
                    return .unknown("The connection dropped before the server answered. Pull down to refresh before you start it again.")
                }
                guard let message = await session.absorb(error) else { return .sessionEnded }
                return .failed(message)
            }
        }.value
    }
}
