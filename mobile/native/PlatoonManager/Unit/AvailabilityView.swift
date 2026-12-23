import PlatoonCore
import SwiftUI

/// Who is free on a day or a range, and who is not and why.
struct AvailabilityView: View {
    @Environment(SessionModel.self) private var session
    @State private var model: AvailabilityModel
    let open: (Route) -> Void

    init(session: SessionModel, unitId: Int, open: @escaping (Route) -> Void) {
        _model = State(initialValue: AvailabilityModel(session: session, unitId: unitId))
        self.open = open
    }

    private var q: AvailabilityQuestion { model.question }

    var body: some View {
        List {
            question
            if let answer = model.answer.value {
                if let error = model.answer.error {
                    StaleSection(message: error, since: model.answer.loadedAt) { await model.reload() }
                }
                results(answer)
            } else {
                Section {
                    LoadingOrFailed(loading: "Checking the schedule…", failed: "Can't check who is free",
                                    error: model.answer.error, isLoading: model.answer.isLoading) { await model.reload() }
                        .frame(maxWidth: .infinity, minHeight: 200)
                }
                .listRowBackground(Color.clear)
            }
        }
        .listStyle(.insetGrouped)
        .navigationTitle("Who\u{2019}s available")
        .navigationBarTitleDisplayMode(.inline)
        .noticeBar(session.notices)
        .keepsCurrent(session, isBehind: { model.answer.isBehind(session) }) { await model.reload() }
    }

    // MARK: - The question

    private var question: some View {
        Section {
            ChoiceGrid(items: AvailabilityQuestion.quick(today: session.today).map(\.question),
                       isSelected: { $0 == q }, choose: { model.ask($0) }) { item in
                Text(AvailabilityQuestion.quick(today: session.today).first { $0.question == item }?.label ?? "")
                    .font(.subheadline.weight(.medium)).multilineTextAlignment(.center)
            }
            .listRowInsets(EdgeInsets(top: 12, leading: 12, bottom: 12, trailing: 12))
            DutyDatePicker(title: q.to.isEmpty ? "Date" : "From", day: q.from) { day in
                var new = q; new.setFrom(day); model.ask(new)
            }
            .accessibilityIdentifier("available-from")
            if q.to.isEmpty {
                Button { var new = q; new.setTo(addDays(q.from, 1)); model.ask(new) } label: {
                    Label("Ask about a range", systemImage: "calendar")
                }
                .accessibilityIdentifier("available-range")
            } else {
                DutyDatePicker(title: "Through", day: q.to, from: addDays(q.from, 1), through: q.lastDay) { day in
                    var new = q; new.setTo(day); model.ask(new)
                }
                .accessibilityIdentifier("available-to")
                Button("One day only") { model.ask(AvailabilityQuestion(from: q.from)) }
            }
        }
    }

    // MARK: - The answer

    @ViewBuilder
    private func results(_ a: Availability) -> some View {
        let isRange = a.span > 1
        let out = a.unavailable.count
        Section {
            VStack(alignment: .leading, spacing: 4) {
                Text("\(Text("\(a.available.count)").font(.title2.bold())) of \(a.available.count + out) available")
                    .monospacedDigit()
                Text(isRange ? "\(absenceRange(from: a.date, to: a.to)), all \(a.span) days" : session.dutyDay.label(for: a.date))
                    .font(.subheadline).foregroundStyle(.secondary)
            }
            .accessibilityElement(children: .combine)
            .accessibilityIdentifier("available-summary")
        }
        if a.available.isEmpty && out == 0 {
            Section { Text("No one in this unit yet.").foregroundStyle(.secondary) }
        } else {
            Section("Available (\(a.available.count))") {
                if a.available.isEmpty { Text("Nobody is free\(isRange ? " on every day" : "").").foregroundStyle(.secondary) }
                ForEach(a.available) { p in row(p.id) { NameText(p) } }
            }
        }
        if !a.partly.isEmpty {
            Section("Free part of the time (\(a.partly.count))") {
                ForEach(a.partly) { p in row(p.id) { outRow(p, span: a.span) } }
            }
        }
        if !a.away.isEmpty {
            Section("Not available (\(a.away.count))") {
                ForEach(a.away) { p in row(p.id) { outRow(p, span: a.span) } }
            }
        }
    }

    private func row(_ id: Int, @ViewBuilder _ content: () -> some View) -> some View {
        Button { open(.soldier(id: id, unitId: model.unitId)) } label: {
            content()
                .frame(maxWidth: .infinity, minHeight: 44, alignment: .leading)
                .contentShape(Rectangle())
                .accessibilityElement(children: .combine)
        }
        .buttonStyle(.plain)
        .accessibilityHint("Opens their page")
    }

    private func outRow(_ p: Availability.Out, span: Int) -> some View {
        VStack(alignment: .leading, spacing: 4) {
            NameText(p)
            FlowRow {
                Badge(status: p.status)
                DetailText([absenceRange(from: p.fromDate, to: p.toDate)])
            }
            if !p.wholeRange {
                Text("Out \(p.days.count) of \(span) days: \(dayRanges(p.days))")
                    .font(.subheadline.weight(.medium)).foregroundStyle(Theme.warning)
                    .fixedSize(horizontal: false, vertical: true)
            }
            if p.hasAnotherAbsence { DetailText(["Includes another absence"]) }
            DetailText([p.notes, p.location])
        }
    }
}

/// A date on the organization's calendar, in and out as YYYY-MM-DD.
struct DutyDatePicker: View {
    @Environment(SessionModel.self) private var session
    let title: String
    let day: String
    var from: String?
    var through: String?
    let choose: (String) -> Void
    @Environment(\.dynamicTypeSize) private var typeSize

    var body: some View {
        let duty = session.dutyDay
        let lower = from.flatMap { duty.date(from: $0) } ?? .distantPast
        let upper = through.flatMap { duty.date(from: $0) } ?? .distantFuture
        let picker = DatePicker(title, selection: Binding(get: { duty.date(from: day) ?? Date() }, set: { choose(duty.string(for: $0)) }),
                                in: lower...max(lower, upper), displayedComponents: .date)
        Group {
            if typeSize.isAccessibilitySize {
                // The system's button is wider than a small phone's row past this size.
                VStack(alignment: .leading) {
                    Text(title).accessibilityHidden(true)
                    picker.labelsHidden().dynamicTypeSize(...DynamicTypeSize.accessibility3)
                }
            } else {
                picker
            }
        }
        .environment(\.calendar, duty.calendar)
        .environment(\.timeZone, duty.timeZone)
    }
}
