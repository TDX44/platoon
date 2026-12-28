import PlatoonCore
import SwiftUI

// The profile form's fields. Each keeps its label above what is typed and what
// is wrong with it below, so neither goes away while typing or at large text.

/// Label, control, error: the frame of every field.
struct FieldFrame<Content: View>: View {
    let label: String
    let error: String?
    @ViewBuilder let content: () -> Content

    var body: some View {
        VStack(alignment: .leading, spacing: 4) {
            Text(label).font(.subheadline).foregroundStyle(.secondary).accessibilityHidden(true)
            content()
            if let error { FieldError(text: error) }
        }
    }
}

struct FieldError: View {
    let text: String

    var body: some View {
        HStack(alignment: .firstTextBaseline, spacing: 4) {
            Image(systemName: "exclamationmark.circle.fill").accessibilityHidden(true)
            Text(text).fixedSize(horizontal: false, vertical: true)
        }
        .font(.subheadline)
        .foregroundStyle(Theme.danger)
    }
}

/// How a field is typed.
struct Typing {
    var keyboard: UIKeyboardType = .default
    var capitals: TextInputAutocapitalization = .words
    var lines = false
}

private extension Binding where Value == String {
    /// For a field that wraps at large text but holds one line: return is not
    /// a character of a name or a number.
    var oneLine: Binding<String> {
        Binding(get: { wrappedValue }, set: { wrappedValue = $0.filter { !$0.isNewline } })
    }
}

struct TypedField: View {
    let label: String
    @Binding var text: String
    var typing = Typing()
    var error: String?
    let id: String
    var focus: FocusState<String?>.Binding
    @Environment(\.dynamicTypeSize) private var typeSize

    var body: some View {
        FieldFrame(label: label, error: error) {
            TextField(label, text: typing.lines ? $text : $text.oneLine, prompt: Text("Not recorded"),
                      axis: typing.lines || typeSize.isAccessibilitySize ? .vertical : .horizontal)
                .keyboardType(typing.keyboard)
                .textInputAutocapitalization(typing.capitals)
                .autocorrectionDisabled(!typing.lines)
                .focused(focus, equals: id)
                .frame(minHeight: 32)
                .accessibilityLabel(label)
                .accessibilityHint(error ?? "")
                .accessibilityIdentifier("field-\(id)")
        }
        // The label is part of the target: the box alone is a thin line.
        .frame(maxWidth: .infinity, alignment: .leading)
        .contentShape(Rectangle())
        .onTapGesture { focus.wrappedValue = id }
    }
}

/// One choice off a list. A stored value the list does not have stays there to
/// be seen, and stays chosen until another one is.
struct ListField: View {
    let label: String
    let options: [String]
    @Binding var value: String
    var error: String?
    let id: String

    var body: some View {
        VStack(alignment: .leading, spacing: 4) {
            Picker(label, selection: $value) {
                ForEach(options, id: \.self) { Text($0.isEmpty ? "Not recorded" : $0).tag($0) }
                if !options.contains(value) { Text("\(value) (not on the list)").tag(value) }
            }
            .pickerStyle(.navigationLink)
            .frame(minHeight: 44)
            .accessibilityIdentifier("field-\(id)")
            if let error { FieldError(text: error) }
        }
    }
}

struct PhoneField: View {
    let label: String
    @Binding var phone: PhoneInput
    var error: String?
    let id: String
    var focus: FocusState<String?>.Binding
    @State private var picksCountry = false
    @Environment(\.dynamicTypeSize) private var typeSize

    private var country: String {
        PHONE_COUNTRIES.first { $0.dial == phone.dial }?.name ?? ""
    }

    var body: some View {
        FieldFrame(label: label, error: error) {
            let large = typeSize.isAccessibilitySize
            let layout = large ? AnyLayout(VStackLayout(alignment: .leading, spacing: 8)) : AnyLayout(HStackLayout(spacing: 8))
            layout {
                Button { picksCountry = true } label: {
                    HStack(spacing: 4) {
                        Text("+\(phone.dial)").monospacedDigit()
                        Image(systemName: "chevron.down").font(.caption2.weight(.semibold))
                    }
                    .padding(.horizontal, 10)
                    .frame(minHeight: 44)
                    .background(Color(uiColor: .tertiarySystemFill), in: RoundedRectangle(cornerRadius: 8))
                    .contentShape(Rectangle())
                }
                .buttonStyle(.plain)
                .fixedSize()
                .accessibilityLabel("\(label) country code")
                .accessibilityValue("\(country), +\(phone.dial)")
                // Not the phone pad: it has no "x" for an extension and no
                // letters for a DSN.
                TextField(label, text: Binding(get: { phone.national }, set: { phone.type($0) }).oneLine,
                          prompt: Text("Not recorded"), axis: large ? .vertical : .horizontal)
                    .keyboardType(.numbersAndPunctuation)
                    .autocorrectionDisabled()
                    .textInputAutocapitalization(.characters)
                    .focused(focus, equals: id)
                    .frame(minHeight: 44)
                    .accessibilityLabel(label)
                    .accessibilityHint(error ?? "")
                    .accessibilityIdentifier("field-\(id)")
            }
        }
        .sheet(isPresented: $picksCountry) { CountryList(dial: phone.dial) { phone.choose(dial: $0) } }
    }
}

private struct CountryList: View {
    @Environment(\.dismiss) private var dismiss
    let dial: String
    let choose: (String) -> Void
    @State private var search = ""

    private var shown: [PhoneCountry] {
        let term = search.trimmingCharacters(in: .whitespaces).lowercased()
        return PHONE_COUNTRIES.filter { term.isEmpty || $0.name.lowercased().contains(term) || "+\($0.dial)".contains(term) }
    }

    var body: some View {
        NavigationStack {
            List(shown, id: \.iso) { c in
                Button { choose(c.dial); dismiss() } label: {
                    HStack {
                        Text(c.name).frame(maxWidth: .infinity, alignment: .leading)
                        Text("+\(c.dial)").foregroundStyle(.secondary).monospacedDigit()
                        if c.dial == dial { Image(systemName: "checkmark").foregroundStyle(Color.accentColor).accessibilityHidden(true) }
                    }
                    .frame(minHeight: 32)
                    .contentShape(Rectangle())
                }
                .buttonStyle(.plain)
                .accessibilityAddTraits(c.dial == dial ? .isSelected : [])
            }
            .searchable(text: $search, prompt: "Country or code")
            .navigationTitle("Country code")
            .navigationBarTitleDisplayMode(.inline)
            .toolbar { ToolbarItem(placement: .cancellationAction) { Button("Cancel") { dismiss() } } }
        }
    }
}

/// A date that may well not be known. Nothing is filled in until "Set" is
/// pressed: a picker on its own always shows a day, and would save it.
struct DateField: View {
    let label: String
    @Binding var value: String
    var error: String?
    let id: String
    @State private var picking = false

    var body: some View {
        VStack(alignment: .leading, spacing: 4) {
            Button { picking = true } label: {
                LabeledContent(label) {
                    HStack(spacing: 8) {
                        Text(value.isEmpty ? "Not recorded" : formatDateWithYear(value)).foregroundStyle(.secondary)
                        // As the pickers beside it have: this row opens something.
                        Image(systemName: "chevron.right").font(.footnote.weight(.semibold))
                            .foregroundStyle(.tertiary).accessibilityHidden(true)
                    }
                }
                .frame(minHeight: 44)
                .contentShape(Rectangle())
            }
            .buttonStyle(.plain)
            .accessibilityHint("Changes the date")
            .accessibilityIdentifier("field-\(id)")
            if let error { FieldError(text: error) }
        }
        .sheet(isPresented: $picking) { DateSheet(label: label, value: $value) }
    }
}

private struct DateSheet: View {
    @Environment(\.dismiss) private var dismiss
    @Environment(SessionModel.self) private var session
    let label: String
    @Binding var value: String
    @State private var picked: Date?

    var body: some View {
        let duty = session.dutyDay
        let start = duty.date(from: value) ?? duty.date(from: session.today) ?? Date()
        NavigationStack {
            VStack(spacing: 16) {
                DatePicker(label, selection: Binding(get: { picked ?? start }, set: { picked = $0 }), displayedComponents: .date)
                    .datePickerStyle(.wheel)
                    .labelsHidden()
                    .environment(\.calendar, duty.calendar)
                    .environment(\.timeZone, duty.timeZone)
                Button("Set \(formatDateWithYear(duty.string(for: picked ?? start)))") {
                    value = duty.string(for: picked ?? start)
                    dismiss()
                }
                .buttonStyle(PrimaryButtonStyle())
                .accessibilityIdentifier("set-date")
                if !value.isEmpty {
                    Button("Clear the date", role: .destructive) { value = ""; dismiss() }.frame(minHeight: 44)
                }
            }
            .padding(16)
            .frame(maxHeight: .infinity, alignment: .top)
            .navigationTitle(label)
            .navigationBarTitleDisplayMode(.inline)
            .toolbar { ToolbarItem(placement: .cancellationAction) { Button("Cancel") { dismiss() } } }
        }
        .presentationDetents([.medium, .large])
    }
}

/// What an older version of the website stored as free text. It stays until
/// somebody says it can go, and can be brought back until it is saved.
struct OldText: View {
    let title: String
    let text: String
    let hint: String
    @Binding var discarded: Bool

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            Text(title).font(.subheadline).foregroundStyle(.secondary)
            Text(text).strikethrough(discarded).foregroundStyle(discarded ? .secondary : .primary)
                .textSelection(.enabled).fixedSize(horizontal: false, vertical: true)
            Text(discarded ? "It goes when you press Save." : hint).font(.subheadline).foregroundStyle(.secondary)
            Button(discarded ? "Keep it" : "Discard it", role: discarded ? nil : .destructive) { discarded.toggle() }
                .buttonStyle(.borderless)
                .frame(minHeight: 44)
        }
    }
}
