import Foundation
import Observation
import SwiftUI

/// One thing the server is asked for, as a screen shows it: the last answer, how
/// old it is, and why the latest try failed. Only the newest request counts, so
/// a slow answer never lands on top of a newer one, nor on top of what a write
/// has changed since it was asked for.
@Observable
@MainActor
final class Live<Value> {
    private(set) var value: Value?
    private(set) var loadedAt: Date?
    /// Why the last load failed; nil once one works.
    private(set) var error: String?
    private(set) var isLoading = false
    @ObservationIgnored private var request = 0
    /// Moves with every `change`. An answer asked for before the last one may be
    /// from before that write.
    @ObservationIgnored private var edits = 0
    /// The session's saves this answer knows about.
    @ObservationIgnored private var savesSeen = -1

    /// Runs in its own task: pull-to-refresh and `.task` cancel their caller as
    /// soon as the screen changes, and a load must still finish.
    @discardableResult
    func load(_ session: SessionModel, _ fetch: @escaping @MainActor () async throws -> Value) async -> Bool {
        request += 1
        let mine = request
        isLoading = true
        return await Task {
            do {
                while true {
                    let saves = session.savesSettled, asked = edits
                    let fresh = try await fetch()
                    guard mine == request else { return false }
                    // Dropping it would leave a pull without an answer: ask again.
                    guard asked == edits else { continue }
                    set(fresh)
                    savesSeen = saves
                    return true
                }
            } catch {
                // A sign-out counts whichever request found it out.
                let message = await session.absorb(error)
                guard mine == request else { return false }
                isLoading = false
                self.error = message ?? (error is CancellationError ? "Loading was interrupted." : nil)
                return false
            }
        }.value
    }

    /// Takes an answer that came another way, such as the reply to a save.
    func set(_ new: Value) {
        request += 1
        value = new
        loadedAt = Date()
        error = nil
        isLoading = false
    }

    /// Puts a write's answer into what is shown. The rest is as old as it was.
    func change(_ edit: (inout Value) -> Void) {
        edits += 1
        if var v = value { edit(&v); value = v }
    }

    /// Asks at once, for a write whose own answer was lost, and shows the result.
    func ask(_ fetch: @MainActor () async throws -> Value) async throws -> Value {
        while true {
            let asked = edits
            let fresh = try await fetch()
            guard asked == edits else { continue }
            set(fresh)
            return fresh
        }
    }

    /// The question changed: the old answer must not stand under the new one.
    func clear() {
        request += 1
        value = nil
        loadedAt = nil
        error = nil
        isLoading = false
    }

    /// Never loaded, not in the last 20 seconds, or somebody was saved since.
    func isBehind(_ session: SessionModel) -> Bool {
        guard let loadedAt, error == nil, savesSeen == session.savesSettled else { return true }
        return Date().timeIntervalSince(loadedAt) > 20
    }
}

extension View {
    /// Loads when the screen appears, on a pull, on returning to the app, at
    /// midnight, and after a save anywhere.
    func keepsCurrent(_ session: SessionModel, isBehind: @escaping () -> Bool,
                      reload: @escaping @MainActor () async -> Void) -> some View {
        task { if isBehind() { await reload() } }
            .refreshable { await reload() }
            .onChange(of: session.wakes) { Task { await reload() } }
            .onChange(of: session.savesSettled) { Task { if isBehind() { await reload() } } }
    }

    /// For a text field several lines tall: on iOS 17 only a tap on its first
    /// line opens the keyboard, and the empty lines below look dead.
    func tapsAnywhere(_ focus: @escaping () -> Void) -> some View {
        contentShape(Rectangle()).simultaneousGesture(TapGesture().onEnded(focus))
    }
}

/// What a screen shows while it has nothing: loading, or why not and Try again.
struct LoadingOrFailed: View {
    let loading: String
    let failed: String
    let error: String?
    let isLoading: Bool
    let retry: @MainActor () async -> Void

    var body: some View {
        if let error, !isLoading {
            ContentUnavailableView {
                Label(failed, systemImage: "wifi.exclamationmark")
            } description: {
                Text(error)
            } actions: {
                Button("Try again") { Task { await retry() } }.buttonStyle(.bordered).controlSize(.large)
            }
        } else {
            ProgressView(loading).controlSize(.large)
        }
    }
}
