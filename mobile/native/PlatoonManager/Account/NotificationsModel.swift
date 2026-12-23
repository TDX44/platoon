import Foundation
import Observation
import PlatoonCore

/// The account's two emails. A switch moves at once and is saved behind it; one
/// save at a time, and what was changed meanwhile goes in the next, so the last
/// tap is what the server ends on.
@Observable
@MainActor
final class NotificationsModel {
    private let session: SessionModel
    private let notices: Notices
    let server = Live<NotificationPrefs>()
    private var sending: NotificationChange?
    private var waiting = NotificationChange()
    private(set) var saveError: String?
    /// With the screen gone, a failure goes to the notices.
    @ObservationIgnored var isOpen = false
    /// Where the notices keep it: no soldier has this id.
    private static let noticeId = -2

    init(session: SessionModel) {
        self.session = session
        notices = session.notices
    }

    var isSaving: Bool { sending != nil }

    /// The server's settings with the changes on their way to it.
    var shown: NotificationPrefs? {
        server.value?.applying(sending ?? NotificationChange()).applying(waiting)
    }

    var clockName: String {
        let zone = session.dutyDay.timeZone
        let name = zone.localizedName(for: .generic, locale: .current)
        return name.map { "\($0) (\(zone.identifier))" } ?? zone.identifier
    }

    func reload() async {
        // An answer from before a save would put the old switch back.
        guard sending == nil else { return }
        await server.load(session) { [session] in try await session.api.get("/api/me/notifications") }
    }

    @discardableResult
    func change(_ new: NotificationChange) -> Task<Void, Never>? {
        guard let shown, shown.applying(new) != shown else { return nil }
        saveError = nil
        waiting = waiting.then(new)
        guard sending == nil else { return nil }
        sending = NotificationChange()
        return Task { await sendAll() }
    }

    private func sendAll() async {
        defer { sending = nil }
        while !waiting.isEmpty {
            let change = waiting
            sending = change
            waiting = NotificationChange()
            do {
                server.set(try await session.api.write("PUT", "/api/me/notifications", body: change).value)
                notices.resolve(Self.noticeId)
            } catch {
                guard let message = await explain(error, change) else { return }
                if message.isEmpty { continue }
                Haptics.failed()
                if isOpen { saveError = message } else { notices.report(Self.noticeId, message) }
            }
        }
    }

    /// Why a change is not on the server, "" when it is after all, nil when the
    /// session screen has taken over.
    private func explain(_ error: Error, _ change: NotificationChange) async -> String? {
        guard error is CancellationError || error as? APIError == .outcomeUnknown else {
            guard let message = await session.absorb(error) else { return nil }
            return "Email notifications were not changed. \(message)"
        }
        do {
            let now: NotificationPrefs = try await session.api.get("/api/me/notifications", retrying: false)
            server.set(now)
            return now.applying(change) == now ? "" : "The connection dropped and email notifications were not changed. Try again."
        } catch {
            guard await session.absorb(error) != nil else { return nil }
            return "The connection dropped while saving. The change may or may not have gone through: open email notifications again to check."
        }
    }
}
