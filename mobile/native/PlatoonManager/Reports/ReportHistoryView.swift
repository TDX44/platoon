import PlatoonCore
import SwiftUI
import UIKit

/// The reports saved for this unit and those below it, newest first. The times
/// are the organization's own, as the server stored them.
struct ReportHistoryView: View {
    @Environment(SessionModel.self) private var session
    let unitId: Int
    let open: (Route) -> Void
    @State private var reports: [SavedReport]?
    @State private var loadedAt: Date?
    @State private var error: String?

    var body: some View {
        List {
            if let reports {
                if let error { StaleSection(message: error, since: loadedAt) { await load() } }
                ForEach(reports) { report in
                    Button { open(.savedReport(id: report.id, unitId: unitId)) } label: { row(report) }
                        .buttonStyle(.plain)
                        .accessibilityIdentifier("saved-\(report.id)")
                }
            }
        }
        .listStyle(.insetGrouped)
        .overlay { placeholder }
        .navigationTitle("Report history")
        .navigationBarTitleDisplayMode(.inline)
        .noticeBar(session.notices)
        .refreshable { await Task { await load() }.value }
        .task { await load() }
    }

    private func row(_ r: SavedReport) -> some View {
        HStack(spacing: 8) {
            VStack(alignment: .leading, spacing: 4) {
                Text(reportStamp(r.createdAt)).font(.body.weight(.medium)).monospacedDigit()
                Text([r.unitName.isEmpty ? "Report" : r.unitName, r.createdBy].filter { !$0.isEmpty }.joined(separator: " · "))
                    .font(.subheadline).foregroundStyle(.secondary)
            }
            .fixedSize(horizontal: false, vertical: true)
            .frame(maxWidth: .infinity, minHeight: 44, alignment: .leading)
            Image(systemName: "chevron.right").font(.footnote.weight(.semibold)).foregroundStyle(.tertiary).accessibilityHidden(true)
        }
        .contentShape(Rectangle())
        .accessibilityElement(children: .combine)
        .accessibilityAddTraits(.isButton)
    }

    @ViewBuilder
    private var placeholder: some View {
        if let reports {
            if reports.isEmpty && error == nil {
                ContentUnavailableView("No saved reports yet", systemImage: "doc.text",
                                       description: Text("Make a report from the roster and it is saved here."))
            }
        } else if let error {
            ContentUnavailableView {
                Label("Can't load report history", systemImage: "wifi.exclamationmark")
            } description: {
                Text(error)
            } actions: {
                Button("Try again") { Task { await load() } }.buttonStyle(.bordered).controlSize(.large)
            }
        } else {
            ProgressView("Loading reports…").controlSize(.large)
        }
    }

    private func load() async {
        do {
            reports = try await session.reports.list(unitId: unitId)
            loadedAt = Date()
            error = nil
        } catch {
            if let message = await session.absorb(error) { self.error = message }
        }
    }
}

/// One saved report, to read, copy or share. That saves nothing new.
struct SavedReportView: View {
    @Environment(SessionModel.self) private var session
    let id: Int
    @State private var report: SavedReport?
    @State private var error: String?

    var body: some View {
        Group {
            if let report {
                ScrollView {
                    VStack(alignment: .leading, spacing: 16) {
                        Text([reportStamp(report.createdAt), report.createdBy].filter { !$0.isEmpty }.joined(separator: " · "))
                            .font(.subheadline).foregroundStyle(.secondary)
                        ReportText(text: report.text)
                    }
                    .padding(16)
                }
                .background(Color(uiColor: .systemGroupedBackground))
                .safeAreaInset(edge: .bottom, spacing: 0) {
                    ShareRow(text: report.text, copied: { UIPasteboard.general.string = report.text })
                        .padding(.horizontal, 16)
                        .padding(.vertical, 12)
                        .background(.bar)
                }
                .navigationTitle(report.unitName.isEmpty ? "Report" : report.unitName)
            } else if let error {
                ContentUnavailableView {
                    Label("Can't open this report", systemImage: "wifi.exclamationmark")
                } description: {
                    Text(error)
                } actions: {
                    Button("Try again") { Task { await load() } }.buttonStyle(.bordered).controlSize(.large)
                }
            } else {
                ProgressView("Loading report…").controlSize(.large)
            }
        }
        .navigationBarTitleDisplayMode(.inline)
        .task { if report == nil { await load() } }
    }

    private func load() async {
        error = nil
        do {
            report = try await session.reports.report(id)
        } catch {
            if let message = await session.absorb(error) { self.error = message }
        }
    }
}
