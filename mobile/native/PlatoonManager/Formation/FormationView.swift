import PlatoonCore
import SwiftUI

/// Formation mode: one soldier at a time, two answers under the thumb. It covers
/// the screen so there is nothing behind it to hit by accident.
struct FormationView: View {
    @Environment(SessionModel.self) private var session
    let model: FormationModel
    /// Back to the roster.
    let close: () -> Void
    @State private var report: ReportModel?

    var body: some View {
        NavigationStack {
            Group {
                switch model.phase {
                case .loading:
                    ProgressView(session.today == model.day || model.day.isEmpty ? "Getting today's roster…" : "New duty day. Getting today's roster…")
                        .controlSize(.large)
                        .frame(maxWidth: .infinity, maxHeight: .infinity)
                case .failed(let message): failed(message)
                case .asking: FormationCardView(model: model)
                case .finished: FormationDoneView(model: model) { report = ReportModel(store: model.store) }
                }
            }
            .navigationTitle("Formation")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar {
                ToolbarItem(placement: .cancellationAction) {
                    Button(model.phase == .finished ? "Close" : "Exit", action: close)
                        .accessibilityIdentifier("formation-exit")
                }
            }
        }
        .task { await model.start() }
        .onChange(of: session.today) { model.dayChanged() }
        .onChange(of: model.store.generation) { model.rosterChanged() }
        .onAppear { UIApplication.shared.isIdleTimerDisabled = true }
        .onDisappear {
            UIApplication.shared.isIdleTimerDisabled = false
            model.close()
        }
        .modifier(FormationQuestions(model: model))
        .sheet(item: $report) { ReportView(model: $0, goMark: close) }
    }

    private func failed(_ message: String) -> some View {
        ContentUnavailableView {
            Label("Can't start formation", systemImage: "wifi.exclamationmark")
        } description: {
            Text("\(message)\n\nFormation only starts from today's roster, so nobody is asked twice or missed.")
        } actions: {
            Button("Try again") { Task { await model.start() } }.buttonStyle(.borderedProminent).controlSize(.large)
        }
    }
}

/// Everything formation asks before it sends: booking over an absence that is
/// running, everyone else at once, and ending an absence with days left.
private struct FormationQuestions: ViewModifier {
    @Bindable var model: FormationModel

    func body(content: Content) -> some View {
        content.alert(title, isPresented: Binding(get: { model.question != nil }, set: { if !$0 { model.question = nil } }),
                      presenting: model.question) { question in
            switch question {
            case .replace(let running, let draft, let person):
                Button("End \(absenceNoun(running.status)) and save", role: .destructive) { model.endAndBook(running, draft, person) }
            case .everyone(let ids):
                Button("Mark present") { model.everyonePresent(ids) }
            case .end(let prompt):
                Button("End \(absenceNoun(prompt.person.status)) and mark present", role: .destructive) { model.endAndMark(prompt) }
            }
            Button("Cancel", role: .cancel) {}
        } message: { question in
            switch question {
            case .replace(let running, let draft, _):
                Text("\([absenceTitle(running), running.notes].filter { !$0.isEmpty }.joined(separator: ", ")).\n\nOnly one absence can be current. Saving \(statusLabel(draft.status)) ends that one now, and it can't be undone.")
            case .everyone(let ids):
                Text("Everyone still to be asked (\(ids.count)) is marked present for today. Anyone already away stays away.")
            case .end(let prompt): Text(endAbsenceQuestion(prompt.person))
            }
        }
    }

    private var title: String {
        switch model.question {
        case .replace(_, _, let person): return "End \(personLabel(person))'s current absence?"
        case .everyone(let ids): return "Mark \(ids.count) present?"
        case .end(let prompt): return "Mark \(personLabel(prompt.person)) present?"
        case nil: return ""
        }
    }
}

/// The answers: as large as the thumb that hits them in the dark.
struct AnswerButtonStyle: ButtonStyle {
    var isPrimary = false
    var minHeight: CGFloat = 64
    @Environment(\.isEnabled) private var isEnabled

    func makeBody(configuration: Configuration) -> some View {
        configuration.label
            .font(minHeight > 80 ? .title2.bold() : .title3.weight(.semibold))
            .dynamicTypeSize(...FormationCardView.largestControl)
            .multilineTextAlignment(.center)
            .foregroundStyle(!isEnabled ? Color.secondary : isPrimary ? Theme.onAccent : Color.primary)
            .padding(.horizontal, 8)
            .padding(.vertical, 8)
            .frame(maxWidth: .infinity, minHeight: minHeight)
            .background(fill.opacity(configuration.isPressed ? 0.75 : 1), in: RoundedRectangle(cornerRadius: 16))
            .contentShape(Rectangle())
    }

    private var fill: Color { isPrimary && isEnabled ? .accentColor : Color(uiColor: .secondarySystemFill) }
}
