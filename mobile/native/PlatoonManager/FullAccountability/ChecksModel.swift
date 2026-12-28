import Foundation
import Observation
import PlatoonCore

/// `GET /api/checks?unit=`: the open checks on a unit, above it and below it, and
/// the ones closed before. Also where a check is started.
@Observable
@MainActor
final class ChecksModel {
    enum StartOutcome: Equatable {
        case started(CheckSummary)
        /// This unit has one open already.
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

    /// The one this unit works on: its own, else the nearest above.
    var current: CheckSummary? { list.value?.current(for: unitId, in: session.unitTree) }
    /// The unit's own. What decides whether another can be started.
    var own: CheckSummary? { list.value?.open.first { $0.unitId == unitId } }
    /// Those that cover only a part of the unit.
    var below: [CheckSummary] {
        list.value.map { list in list.open.filter { list.scope($0, of: unitId, in: session.unitTree) == .below } } ?? []
    }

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
                if !(await reload()) {
                    // It is open, whether or not the list can be had.
                    list.change { l in if !l.open.contains(where: { $0.id == reply.check.id }) { l.open.insert(reply.check, at: 0) } }
                }
                Haptics.marked()
                return .started(reply.check)
            } catch APIError.server(status: 409, _, _) {
                // `check_open`: this unit has one already, and the list has it.
                await reload()
                if let own { return .alreadyOpen(own) }
                // A server from before units could each have their own refuses
                // for one above or below, too.
                guard let other = current ?? below.first else { return .alreadyOpen(nil) }
                return .failed("\(other.name) is already open for \(other.unitName) and covers the same soldiers.")
            } catch {
                if error is CancellationError || error as? APIError == .outcomeUnknown {
                    // Started or not, the list says.
                    if let now = try? await fetch() {
                        list.set(now)
                        // One above or below was not started by this.
                        if let own { return .started(own) }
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
