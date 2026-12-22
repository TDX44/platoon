import PlatoonCore
import SwiftUI

/// The soldier being asked about, and the answers for the step they are on.
struct FormationCardView: View {
    @Environment(\.accessibilityReduceMotion) private var reduceMotion
    @Environment(\.dynamicTypeSize) private var typeSize
    let model: FormationModel
    @AccessibilityFocusState private var focusOnCard: Bool

    /// Past this the answers are no longer under the thumb (iPad).
    private static let maxWidth: CGFloat = 560

    var body: some View {
        VStack(spacing: 0) {
            progress
            if let p = model.current {
                GeometryReader { space in
                    ScrollView {
                        VStack(spacing: 24) {
                            Spacer(minLength: 0)
                            SoldierCard(person: p, model: model)
                                .id(model.cardNumber)
                                .transition(reduceMotion ? .identity : .push(from: .trailing))
                                .accessibilityFocused($focusOnCard)
                            Spacer(minLength: 0)
                            if model.step == .why { reasons }
                        }
                        .padding(16)
                        .frame(maxWidth: Self.maxWidth, minHeight: space.size.height)
                        .frame(maxWidth: .infinity)
                    }
                    .scrollBounceBehavior(.basedOnSize)
                }
                answers(p)
                    .padding(.horizontal, 16)
                    .padding(.top, 8)
                    .frame(maxWidth: Self.maxWidth)
            } else {
                Spacer()
            }
        }
        .animation(reduceMotion ? nil : .easeOut(duration: 0.2), value: model.cardNumber)
        .onAppear { focusOnCard = true }
        .onChange(of: model.cardNumber) {
            // The old card has to be gone before VoiceOver can move to the new.
            focusOnCard = false
            Task {
                try? await Task.sleep(for: .milliseconds(250))
                focusOnCard = true
            }
        }
    }

    // MARK: - Above the card

    private var progress: some View {
        VStack(alignment: .leading, spacing: 8) {
            Text("\(model.run.index + 1) of \(model.run.ids.count)")
                .font(.headline).monospacedDigit()
                .accessibilityIdentifier("formation-position")
            ProgressView(value: Double(model.run.index), total: Double(max(model.run.ids.count, 1)))
                .accessibilityHidden(true)
            if let note = model.note { banner(note, "info.circle.fill", Color.accentColor) }
            if let text = comingBack { banner(text, "exclamationmark.triangle.fill", Theme.danger) }
        }
        .padding(.horizontal, 16)
        .padding(.top, 8)
        .frame(maxWidth: Self.maxWidth)
    }

    private var comingBack: String? {
        let people = model.comingBack
        guard let first = people.first else { return nil }
        return people.count == 1
            ? "\(personLabel(first)) wasn't saved. You'll be asked again at the end."
            : "\(people.count) answers weren't saved. You'll be asked again at the end."
    }

    private func banner(_ text: String, _ symbol: String, _ color: Color) -> some View {
        Label { Text(text).fixedSize(horizontal: false, vertical: true) } icon: { Image(systemName: symbol).foregroundStyle(color) }
            .font(.subheadline)
            .accessibilityElement(children: .combine)
    }

    // MARK: - Below it

    @ViewBuilder
    private func answers(_ p: Person) -> some View {
        VStack(spacing: 8) {
            switch model.step {
            case .card: cardAnswers(p)
            case .why: EmptyView()
            case .until(let status): UntilStep(model: model, status: status).id(model.cardNumber)
            case .reason(let status): ReasonStep(model: model, status: status).id(model.cardNumber)
            }
            foot(p)
        }
        .disabled(model.busy != nil)
    }

    @ViewBuilder
    private func cardAnswers(_ p: Person) -> some View {
        switch model.busy {
        case .marking(let done, let total):
            waiting("Marking present: \(done) of \(total)")
        case .saving:
            waiting("Saving…")
        case nil:
            if model.isSaving(p.id) {
                waiting("Saving the last answer for \(personLabel(p))…")
            } else {
                ButtonRow {
                    Button("Not here") { model.notHere() }
                        .buttonStyle(AnswerButtonStyle(minHeight: tall))
                        .accessibilityIdentifier("formation-not-here")
                    Button("Present") { model.present() }
                        .buttonStyle(AnswerButtonStyle(isPrimary: true, minHeight: tall))
                        .accessibilityIdentifier("formation-present")
                }
            }
            if model.isSaving(p.id) || model.problems[p.id] != nil || formationNow(p, today: model.day) != nil {
                Button(model.isSaving(p.id) ? "Go on" : "Keep as is") { model.keep() }
                    .font(.headline)
                    .frame(maxWidth: .infinity, minHeight: 44)
                    .accessibilityHint("Next soldier, without changing this one")
            }
        }
    }

    private var tall: CGFloat { typeSize.isAccessibilitySize ? 88 : 120 }

    private func waiting(_ text: String) -> some View {
        HStack(spacing: 12) {
            ProgressView()
            Text(text).font(.headline).monospacedDigit()
        }
        .frame(maxWidth: .infinity, minHeight: tall)
        .accessibilityElement(children: .combine)
    }

    /// Late to FTR, in the order they are said at formation.
    private var reasons: some View {
        VStack(alignment: .leading, spacing: 12) {
            Text("Why are they not here?").font(.headline)
            if model.busy != nil {
                waiting("Saving…")
            } else {
                let columns = Array(repeating: GridItem(.flexible(), spacing: 12), count: typeSize.isAccessibilitySize ? 1 : 2)
                LazyVGrid(columns: columns, spacing: 12) {
                    ForEach(FORMATION_REASONS, id: \.self) { status in
                        Button { model.pick(status) } label: { Text(statusLabel(status)) }
                            .buttonStyle(AnswerButtonStyle())
                            .accessibilityIdentifier("formation-\(status)")
                    }
                }
            }
        }
    }

    private func foot(_ p: Person) -> some View {
        let count = model.step == .card ? model.remaining.count : 0
        return ButtonRow {
            switch model.step {
            case .card:
                if let previous = model.previous {
                    footButton("Back", "chevron.backward") { model.back() }
                        .accessibilityLabel("Back to \(personLabel(previous))")
                        .accessibilityIdentifier("formation-back")
                }
            case .why: footButton("Cancel", nil) { model.back() }
            case .until, .reason: footButton("Pick another reason", "chevron.backward") { model.back() }
            }
            if !typeSize.isAccessibilitySize { Spacer(minLength: 0) }
            if count > 1 {
                footButton("Everyone else present", nil) { model.askEveryone() }
                    .accessibilityIdentifier("formation-everyone")
            }
        }
        .frame(minHeight: 52)
    }

    private func footButton(_ title: String, _ symbol: String?, _ action: @escaping () -> Void) -> some View {
        Button(action: action) {
            HStack(spacing: 4) {
                if let symbol { Image(systemName: symbol) }
                Text(title)
            }
            .frame(minHeight: 44)
            .contentShape(Rectangle())
        }
    }
}

/// Rank and last name the way they are called out, first name smaller, the
/// sub-unit when the formation covers more than one, and what the books say.
private struct SoldierCard: View {
    @Environment(SessionModel.self) private var session
    @ScaledMetric(relativeTo: .largeTitle) private var size: CGFloat = 44
    let person: Person
    let model: FormationModel

    private var unit: String? {
        person.unitId == model.store.unitId ? nil : session.unitTree.unitById(person.unitId)?.name
    }

    var body: some View {
        VStack(spacing: 8) {
            name
            if !person.first.isEmpty { Text(person.first).font(.title2) }
            if let unit { Text(unit).font(.title3).foregroundStyle(.secondary) }
            if let now = formationNow(person, today: model.day) {
                let colors = Theme.badge(person.status)
                Text(now)
                    .font(.headline)
                    .foregroundStyle(colors.text)
                    .padding(.horizontal, 12).padding(.vertical, 6)
                    .background(colors.fill, in: RoundedRectangle(cornerRadius: 8))
                    .padding(.top, 8)
            }
            if let problem = model.problems[person.id] {
                Label(problem, systemImage: "exclamationmark.triangle.fill")
                    .font(.subheadline)
                    .foregroundStyle(Theme.danger)
                    .fixedSize(horizontal: false, vertical: true)
                    .padding(.top, 8)
            }
        }
        .multilineTextAlignment(.center)
        .frame(maxWidth: .infinity)
        .accessibilityElement(children: .ignore)
        .accessibilityLabel(spoken)
        .accessibilityAddTraits(.isHeader)
        .accessibilityIdentifier("formation-card")
    }

    /// On one line when it fits, else a line for each part: a long name breaks
    /// between its halves and never inside one.
    private var name: some View {
        ViewThatFits(in: .horizontal) {
            Text(personLabel(person)).lineLimit(1)
            VStack(spacing: 0) {
                ForEach(Array(parts.enumerated()), id: \.offset) { Text($0.element).lineLimit(1).minimumScaleFactor(0.4) }
            }
        }
        .font(.system(size: size, weight: .bold))
    }

    private var parts: [String] {
        let last = person.last.split(separator: "-").map(String.init)
        let halves = last.enumerated().map { $0.offset < last.count - 1 ? $0.element + "-" : $0.element }
        return ([person.rank] + (halves.isEmpty ? [person.last] : halves)).filter { !$0.isEmpty }
    }

    private var spoken: String {
        [personLabel(person) + (person.first.isEmpty ? "" : ", \(person.first)"), unit,
         "\(model.run.index + 1) of \(model.run.ids.count)", formationNow(person, today: model.day), model.problems[person.id]]
            .compactMap { $0 }.joined(separator: ". ")
    }
}

/// Leave, pass or TDY: "Today only" is one tap; a later end is picked on the
/// organization's calendar and named on the button before it is saved.
private struct UntilStep: View {
    let model: FormationModel
    let status: String
    @State private var picking = false
    @State private var picked = ""

    private var duty: DutyDay { model.store.session.dutyDay }

    var body: some View {
        VStack(alignment: .leading, spacing: 12) {
            Text("\(statusLabel(status)) until when?").font(.headline).accessibilityAddTraits(.isHeader)
            if model.busy != nil {
                HStack(spacing: 12) { ProgressView(); Text("Saving…").font(.headline) }.frame(maxWidth: .infinity, minHeight: 64)
            } else {
                if picking {
                    DatePicker("Last day of \(statusLabel(status))", selection: date, in: (duty.date(from: model.day) ?? Date())...,
                               displayedComponents: .date)
                        .datePickerStyle(.graphical)
                        // Days on the organization's calendar, not the phone's.
                        .environment(\.calendar, duty.calendar)
                        .environment(\.timeZone, duty.timeZone)
                        .accessibilityIdentifier("formation-calendar")
                }
                ButtonRow {
                    if picking {
                        Button("Today only") { model.pickEnd("") }.buttonStyle(AnswerButtonStyle())
                        Button(picked.isEmpty ? "Pick a day" : "\(statusLabel(status)) to \(formatDateShort(picked))") { model.pickEnd(picked) }
                            .buttonStyle(AnswerButtonStyle(isPrimary: true))
                            .disabled(picked.isEmpty)
                            .accessibilityIdentifier("formation-until-save")
                    } else {
                        Button("Until a date…") { picking = true }.buttonStyle(AnswerButtonStyle())
                            .accessibilityIdentifier("formation-until-date")
                        Button("Today only") { model.pickEnd("") }.buttonStyle(AnswerButtonStyle(isPrimary: true))
                            .accessibilityIdentifier("formation-today-only")
                    }
                }
            }
        }
    }

    private var date: Binding<Date> {
        Binding(get: { duty.date(from: picked.isEmpty ? model.day : picked) ?? Date() }, set: { picked = duty.string(for: $0) })
    }
}

/// Excused or other: the reason in the web's words, and never required.
private struct ReasonStep: View {
    let model: FormationModel
    let status: String
    @State private var reason = ""
    /// The web's `maxlength`.
    private static let limit = 120

    var body: some View {
        if let field = REASON_FIELDS[status] {
            VStack(alignment: .leading, spacing: 12) {
                Text("\(field.label) (optional)").font(.headline).accessibilityAddTraits(.isHeader)
                if model.busy != nil {
                    HStack(spacing: 12) { ProgressView(); Text("Saving…").font(.headline) }.frame(maxWidth: .infinity, minHeight: 64)
                } else {
                    ChoiceGrid(items: field.options, isSelected: { $0 == reason }, choose: { reason = $0 }) { option in
                        Text(option).font(.subheadline).multilineTextAlignment(.center)
                    }
                    TextField(field.placeholder, text: $reason)
                        .textFieldStyle(.roundedBorder)
                        .submitLabel(.done)
                        .accessibilityLabel(field.label)
                        .accessibilityIdentifier("formation-reason")
                        .onChange(of: reason) { if reason.count > Self.limit { reason = String(reason.prefix(Self.limit)) } }
                    ButtonRow {
                        Button("Skip") { model.pickReason("") }.buttonStyle(AnswerButtonStyle())
                            .accessibilityHint("Saves \(statusLabel(status)) without a reason")
                        Button("Save \(statusLabel(status))") { model.pickReason(reason) }
                            .buttonStyle(AnswerButtonStyle(isPrimary: true))
                            .accessibilityIdentifier("formation-reason-save")
                    }
                }
            }
        }
    }
}
