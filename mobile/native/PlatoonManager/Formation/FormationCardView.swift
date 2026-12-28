import PlatoonCore
import SwiftUI

/// The soldier being asked about, and the answers for the step they are on.
struct FormationCardView: View {
    @Environment(\.accessibilityReduceMotion) private var reduceMotion
    @Environment(\.dynamicTypeSize) private var typeSize
    let model: FormationModel
    @AccessibilityFocusState private var focusOnCard: Bool
    /// What the step on screen has been given so far.
    @State private var isPicking = false
    @State private var picked = ""
    @State private var reason = ""

    /// Past this the answers are no longer under the thumb (iPad).
    private static let maxWidth: CGFloat = 560

    var body: some View {
        VStack(spacing: 0) {
            progress
            if let p = model.current {
                // The calendar fills a small phone. Whose leave it is and what is
                // asked stay above it, not scrolled away.
                if isPicking, case .until(let status) = model.step {
                    VStack(spacing: 2) {
                        SoldierCard(person: p, model: model, size: .line)
                        UntilQuestion.heading(status).dynamicTypeSize(...DynamicTypeSize.xxxLarge)
                    }
                        .padding(.horizontal, 16)
                        .padding(.top, 8)
                        .frame(maxWidth: Self.maxWidth)
                }
                // The question scrolls when it has to; the answers never do.
                GeometryReader { space in
                    ScrollViewReader { scroll in
                        ScrollView {
                            VStack(spacing: isPicking ? 0 : 24) {
                                if !isPicking {
                                    Spacer(minLength: 0)
                                    SoldierCard(person: p, model: model, size: model.step == .card ? .full : .compact)
                                        .id(model.cardNumber)
                                        .transition(reduceMotion ? .identity : .push(from: .trailing))
                                        .accessibilityFocused($focusOnCard)
                                }
                                Spacer(minLength: 0)
                                question.id("question")
                            }
                            .padding(.horizontal, 16)
                            .padding(.vertical, isPicking ? 4 : 12)
                            .frame(maxWidth: Self.maxWidth, minHeight: space.size.height)
                            .frame(maxWidth: .infinity)
                        }
                        .scrollBounceBehavior(.basedOnSize)
                        .scrollIndicatorsFlash(trigger: model.cardNumber)
                        .scrollDismissesKeyboard(.interactively)
                        // Each step starts at the name, however far the last was scrolled.
                        .onChange(of: model.step) { scroll.scrollTo(model.cardNumber, anchor: .top) }
                        .onChange(of: isPicking) { if isPicking { scroll.scrollTo("question", anchor: .bottom) } }
                    }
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
        .onChange(of: model.step) { isPicking = false; picked = ""; reason = "" }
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
                .dynamicTypeSize(...Self.largestControl)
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

    /// What the step asks, under the soldier's name.
    @ViewBuilder
    private var question: some View {
        switch model.step {
        case .card: EmptyView()
        case .why: reasons
        case .until(let status):
            UntilQuestion(status: status, day: model.day, duty: model.store.session.dutyDay, isPicking: isPicking, picked: $picked)
                .disabled(model.busy != nil)
        case .reason(let status):
            ReasonQuestion(status: status, reason: $reason).disabled(model.busy != nil)
        }
    }

    private func answers(_ p: Person) -> some View {
        VStack(spacing: 8) {
            switch model.step {
            case .card: cardAnswers(p)
            case .why: EmptyView()
            case .until(let status): untilAnswers(status)
            case .reason(let status): reasonAnswers(status)
            }
            foot
        }
        .disabled(model.busy != nil)
    }

    @ViewBuilder
    private func cardAnswers(_ p: Person) -> some View {
        books(p)
        switch model.busy {
        case .marking(let done, let total):
            waiting("Marking present: \(done) of \(total)")
        case .saving:
            waiting("Saving…")
        case nil:
            if model.isSaving(p.id) {
                waiting("Saving the last answer for \(personLabel(p))…")
            } else {
                HStack(spacing: 12) {
                    Button("Not here") { model.notHere() }
                        .buttonStyle(AnswerButtonStyle(minHeight: Self.tall))
                        .accessibilityIdentifier("formation-not-here")
                    Button("Present") { model.present() }
                        .buttonStyle(AnswerButtonStyle(isPrimary: true, minHeight: Self.tall))
                        .accessibilityIdentifier("formation-present")
                }
            }
        }
    }

    /// What the roster has for a soldier who isn't simply unaccounted, and the
    /// way on that changes nothing. Above the answers, which stay where the
    /// thumb found them on the card before.
    @ViewBuilder
    private func books(_ p: Person) -> some View {
        let now = formationNow(p, today: model.day)
        let isSaving = model.isSaving(p.id)
        if model.busy == nil, now != nil || isSaving || model.problems[p.id] != nil {
            HStack(spacing: 12) {
                if let now {
                    let colors = Theme.badge(p.status)
                    Text(now)
                        .font(.headline)
                        .foregroundStyle(colors.text)
                        .fixedSize(horizontal: false, vertical: true)
                        .padding(.horizontal, 12).padding(.vertical, 6)
                        .background(colors.fill, in: RoundedRectangle(cornerRadius: 8))
                        // The card says it.
                        .accessibilityHidden(true)
                }
                Spacer(minLength: 0)
                Button(isSaving ? "Go on" : now == nil ? "Leave unaccounted" : "Keep as is") { model.keep() }
                    .font(.headline)
                    .frame(minHeight: 44)
                    .fixedSize()
                    .accessibilityHint("Next soldier, without changing this one")
                    .accessibilityIdentifier("formation-keep")
            }
            .dynamicTypeSize(...DynamicTypeSize.accessibility1)
        }
    }

    /// "Today only" is one tap; a later end is picked on the calendar and named
    /// on the button before it is saved.
    @ViewBuilder
    private func untilAnswers(_ status: String) -> some View {
        if model.busy != nil {
            waiting("Saving…")
        } else {
            HStack(spacing: 12) {
                if isPicking {
                    Button("Today only") { model.pickEnd("") }.buttonStyle(AnswerButtonStyle())
                    Button(picked.isEmpty ? "Pick a day" : "\(statusLabel(status)) to \(formatDateShort(picked))") { model.pickEnd(picked) }
                        .buttonStyle(AnswerButtonStyle(isPrimary: true))
                        .disabled(picked.isEmpty)
                        .accessibilityIdentifier("formation-until-save")
                } else {
                    Button("Until a date…") { isPicking = true }.buttonStyle(AnswerButtonStyle())
                        .accessibilityIdentifier("formation-until-date")
                    Button("Today only") { model.pickEnd("") }.buttonStyle(AnswerButtonStyle(isPrimary: true))
                        .accessibilityIdentifier("formation-today-only")
                }
            }
        }
    }

    @ViewBuilder
    private func reasonAnswers(_ status: String) -> some View {
        if model.busy != nil {
            waiting("Saving…")
        } else {
            HStack(spacing: 12) {
                Button("Skip") { model.pickReason("") }.buttonStyle(AnswerButtonStyle())
                    .accessibilityHint("Saves \(statusLabel(status)) without a reason")
                Button("Save \(statusLabel(status))") { model.pickReason(reason) }
                    .buttonStyle(AnswerButtonStyle(isPrimary: true))
                    .accessibilityIdentifier("formation-reason-save")
            }
        }
    }

    private static let tall: CGFloat = 120
    /// The controls under the card stop growing here, or they would push the
    /// soldier's name off a small phone. Every one of them is already large.
    static let largestControl = DynamicTypeSize.accessibility2

    private func waiting(_ text: String) -> some View {
        HStack(spacing: 12) {
            ProgressView()
            Text(text).font(.headline).monospacedDigit().fixedSize(horizontal: false, vertical: true)
        }
        .dynamicTypeSize(...Self.largestControl)
        .frame(maxWidth: .infinity, minHeight: Self.tall)
        .accessibilityElement(children: .combine)
    }

    /// Late to FTR, in the order they are said at formation.
    private var reasons: some View {
        VStack(alignment: .leading, spacing: 12) {
            Text("Why are they not here?").font(.headline).accessibilityAddTraits(.isHeader)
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

    private var foot: some View {
        let count = model.step == .card ? model.remaining.count : 0
        return HStack(spacing: 12) {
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
            Spacer(minLength: 0)
            if count > 1 {
                footButton("Everyone else present", nil) { model.askEveryone() }
                    .accessibilityIdentifier("formation-everyone")
            }
        }
        .frame(minHeight: 52)
        // On one line, so that the answers above don't move from card to card.
        .dynamicTypeSize(...DynamicTypeSize.xxxLarge)
    }

    private func footButton(_ title: String, _ symbol: String?, _ action: @escaping () -> Void) -> some View {
        Button(action: action) {
            HStack(spacing: 4) {
                if let symbol { Image(systemName: symbol) }
                Text(title).multilineTextAlignment(.leading).fixedSize(horizontal: false, vertical: true)
            }
            .frame(minHeight: 44)
            .contentShape(Rectangle())
        }
        .accessibilityShowsLargeContentViewer()
    }
}

/// Rank and last name the way they are called out, first name smaller, the
/// sub-unit when the formation covers more than one, and what the books say.
private struct SoldierCard: View {
    @Environment(SessionModel.self) private var session
    enum Size {
        case full
        /// Once the leader is past "who", the name makes room for the question.
        case compact
        /// And over the calendar, one line.
        case line
    }

    @ScaledMetric(relativeTo: .largeTitle) private var points: CGFloat = 44
    let person: Person
    let model: FormationModel
    let size: Size

    private var unit: String? {
        person.unitId == model.store.unitId ? nil : session.unitTree.unitById(person.unitId)?.name
    }

    var body: some View {
        VStack(spacing: 8) {
            name
            switch size {
            case .line: EmptyView()
            case .compact:
                let line = [person.first, unit ?? ""].filter { !$0.isEmpty }.joined(separator: " · ")
                if !line.isEmpty { Text(line).font(.body).foregroundStyle(.secondary) }
            case .full:
                if !person.first.isEmpty { Text(person.first).font(.title2) }
                if let unit { Text(unit).font(.title3).foregroundStyle(.secondary) }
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
        .dynamicTypeSize(...(size == .line ? DynamicTypeSize.xxxLarge : .accessibility3))
        .frame(maxWidth: .infinity)
        .accessibilityElement(children: .ignore)
        .accessibilityLabel(spoken)
        .accessibilityAddTraits(.isHeader)
        .accessibilityIdentifier("formation-card")
    }

    /// On one line when it fits, else a line for each part: a long name breaks
    /// between its halves and never inside one.
    @ViewBuilder
    private var name: some View {
        if size == .line {
            Text(personLabel(person)).font(.title2.bold()).lineLimit(1).minimumScaleFactor(0.5)
        } else {
            ViewThatFits(in: .horizontal) {
                Text(personLabel(person)).lineLimit(1)
                VStack(spacing: 0) {
                    ForEach(Array(parts.enumerated()), id: \.offset) { Text($0.element).lineLimit(1).minimumScaleFactor(0.4) }
                }
            }
            .font(.system(size: size == .compact ? points * 0.65 : points, weight: .bold))
        }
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

/// Leave, pass or TDY: until when, on the organization's calendar.
private struct UntilQuestion: View {
    let status: String
    let day: String
    let duty: DutyDay
    let isPicking: Bool
    @Binding var picked: String

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            if !isPicking {
                Self.heading(status)
            } else {
                DatePicker("Last day of \(statusLabel(status))", selection: date, in: (duty.date(from: day) ?? Date())...,
                           displayedComponents: .date)
                    .datePickerStyle(.graphical)
                    // Days on the organization's calendar, not the phone's.
                    .environment(\.calendar, duty.calendar)
                    .environment(\.timeZone, duty.timeZone)
                    .accessibilityIdentifier("formation-calendar")
            }
        }
        .frame(maxWidth: .infinity, alignment: .leading)
    }

    static func heading(_ status: String) -> some View {
        Text("\(statusLabel(status)) until when?")
            .font(.headline)
            .fixedSize(horizontal: false, vertical: true)
            .accessibilityAddTraits(.isHeader)
    }

    private var date: Binding<Date> {
        Binding(get: { duty.date(from: picked.isEmpty ? day : picked) ?? Date() }, set: { picked = duty.string(for: $0) })
    }
}

/// Excused or other: the reason in the web's words, and never required.
private struct ReasonQuestion: View {
    let status: String
    @Binding var reason: String
    /// The web's `maxlength`.
    private static let limit = 120

    var body: some View {
        if let field = REASON_FIELDS[status] {
            VStack(alignment: .leading, spacing: 12) {
                Text("\(field.label) (optional)")
                    .font(.headline)
                    .fixedSize(horizontal: false, vertical: true)
                    .accessibilityAddTraits(.isHeader)
                ChoiceGrid(items: field.options, isSelected: { $0 == reason }, choose: { reason = $0 }, minimum: 104) { option in
                    Text(option).font(.subheadline).multilineTextAlignment(.center)
                }
                TextField(field.placeholder, text: $reason)
                    .textFieldStyle(.roundedBorder)
                    .submitLabel(.done)
                    .accessibilityLabel(field.label)
                    .accessibilityIdentifier("formation-reason")
                    .onChange(of: reason) { if reason.count > Self.limit { reason = String(reason.prefix(Self.limit)) } }
            }
        }
    }
}
