import AVFoundation
import PhotosUI
import PlatoonCore
import SwiftUI

/// A photo or a list of names in, the people on it marked accounted for, and what
/// it left open to settle one by one.
struct QuickMarkView: View {
    @Environment(\.dismiss) private var dismiss
    @Bindable var model: QuickMarkModel
    @State private var picked: PhotosPickerItem?
    @State private var choosesPhoto = false
    @State private var takesPhoto = false
    @State private var cameraIsOff = false
    @FocusState private var typing: Bool

    var body: some View {
        NavigationStack {
            if model.result == nil { compose } else { QuickMarkResultView(model: model) { dismiss() } }
        }
        .interactiveDismissDisabled(!model.isEmpty || model.isReading || model.isSaving || model.isUndoing)
        .photosPicker(isPresented: $choosesPhoto, selection: $picked, matching: .images)
        .onChange(of: picked) { _, item in
            guard let item else { return }
            picked = nil   // so the same photo can be picked again
            model.pick { try await item.loadTransferable(type: Data.self) }
        }
        .fullScreenCover(isPresented: $takesPhoto) {
            CameraView { image in
                takesPhoto = false
                if let image { model.pick { image.jpegData(compressionQuality: 0.95) } }
            }
            .ignoresSafeArea()
        }
        .alert("The camera is off for this app", isPresented: $cameraIsOff) {
            Button("Open Settings") { if let url = URL(string: UIApplication.openSettingsURLString) { UIApplication.shared.open(url) } }
            Button("Cancel", role: .cancel) {}
        } message: {
            Text("Turn it on in Settings, or choose a photo you have already taken.")
        }
    }

    // MARK: - What to read

    private var compose: some View {
        ScrollViewReader { proxy in
            form
                // On a small phone the keyboard leaves room for a line or two: the
                // one being written must be among them.
                .onChange(of: typing) { _, on in
                    guard on else { return }
                    Task {
                        try? await Task.sleep(for: .milliseconds(400))   // the keyboard is up by then
                        withAnimation { proxy.scrollTo(Self.names, anchor: .bottom) }
                    }
                }
                .onChange(of: model.text.split(separator: "\n", omittingEmptySubsequences: false).count) {
                    if typing { proxy.scrollTo(Self.names, anchor: .bottom) }
                }
        }
        .navigationTitle("Mark from a photo or list")
        .navigationBarTitleDisplayMode(.inline)
        .toolbar {
            ToolbarItem(placement: .cancellationAction) {
                Button("Cancel") { dismiss() }
            }
        }
        .safeAreaInset(edge: .bottom, spacing: 0) { bar }
    }

    private static let names = "names"

    private var form: some View {
        Form {
            // First, because below the box it would be under the keyboard.
            Section {
                Text("A sign-in sheet, a whiteboard or a chat screenshot works. Everyone it clearly matches is marked accounted for, and you can undo it.\n\nThe photo or list, and the names on this check, are sent to Claude, an AI service, to be read.")
                    .font(.subheadline).foregroundStyle(.secondary)
            }
            .listRowBackground(Color.clear)
            .listRowInsets(EdgeInsets(top: 0, leading: 20, bottom: 0, trailing: 20))
            Section { photo }
                .disabled(model.isReading)
                .opacity(model.isReading ? 0.5 : 1)
            Section {
                TextField("SGT Smith\nSPC Lee\nJohnson, Amy", text: $model.text, axis: .vertical)
                    .lineLimit(4...10)
                    .focused($typing)
                    .tapsAnywhere { typing = true }
                    .autocorrectionDisabled()
                    .disabled(model.isReading)
                    .accessibilityLabel("Names")
                    .accessibilityIdentifier("quick-mark-text")
                    .id(Self.names)
            } header: {
                Text("Or paste the names")
            } footer: {
                let left = QUICK_MARK_MAX_TEXT - model.text.unicodeScalars.count
                if left < 200 {
                    Text(left < 0 ? "\(-left) characters too long" : "\(left) characters left")
                        .foregroundStyle(left < 0 ? Theme.danger : .secondary).monospacedDigit()
                }
            }
        }
        .contentMargins(.top, 12, for: .scrollContent)
        .listSectionSpacing(12)
        .scrollDismissesKeyboard(.interactively)
    }

    @ViewBuilder
    private var photo: some View {
        if let data = model.photo, let image = UIImage(data: data) {
            Image(uiImage: image)
                .resizable()
                .scaledToFit()
                .frame(maxWidth: .infinity, maxHeight: 220)
                .clipShape(RoundedRectangle(cornerRadius: 8))
                .accessibilityLabel("The photo to be read")
                .accessibilityIdentifier("quick-mark-photo")
        }
        if model.isPreparing {
            HStack(spacing: 8) { ProgressView(); Text("Preparing the photo…") }.frame(minHeight: 44)
        }
        if UIImagePickerController.isSourceTypeAvailable(.camera) {
            Button(action: openCamera) {
                Label(model.photo == nil ? "Take a photo" : "Take another photo", systemImage: "camera").frame(minHeight: 28)
            }
            .accessibilityIdentifier("quick-mark-camera")
        }
        Button { typing = false; choosesPhoto = true } label: {
            Label(model.photo == nil ? "Choose a photo" : "Choose another photo", systemImage: "photo.on.rectangle").frame(minHeight: 28)
        }
        .accessibilityIdentifier("quick-mark-library")
        if model.photo != nil || model.isPreparing {
            Button(role: .destructive) { model.removePhoto() } label: {
                Label("Remove photo", systemImage: "trash").foregroundStyle(Theme.danger).frame(minHeight: 28)
            }
            .accessibilityIdentifier("quick-mark-remove")
        }
    }

    private func openCamera() {
        typing = false
        // Without this the camera would open on a black screen that says nothing.
        switch AVCaptureDevice.authorizationStatus(for: .video) {
        case .denied, .restricted: cameraIsOff = true
        default: takesPhoto = true
        }
    }

    private var bar: some View {
        VStack(spacing: 0) {
            if model.isReading {
                HStack(spacing: 12) {
                    Text("This can take up to half a minute.").font(.subheadline).foregroundStyle(.secondary)
                        .frame(maxWidth: .infinity, alignment: .leading)
                    Button("Stop") { model.stop() }
                        .font(.body.weight(.semibold))
                        .frame(minWidth: 60, minHeight: 44)
                        .contentShape(Rectangle())
                        .accessibilityIdentifier("quick-mark-stop")
                }
                .padding(.horizontal, 16)
                .padding(.top, 4)
                .background(.bar)
            }
            SaveBar(title: model.isPreparing ? "Preparing the photo…" : model.wait > 0 ? "Try again in \(model.wait) s" : "Mark accounted for",
                    saving: model.isReading, error: model.message, identifier: "quick-mark-read",
                    savingTitle: "Reading the names…", disabled: !model.canRead) {
                // Finish the typing first: iOS 17 writes a disabled field's text back late.
                typing = false
                if model.read() != nil {
                    UIAccessibility.post(notification: .announcement, argument: "Reading the names. This can take up to half a minute.")
                }
            }
        }
        // Any larger and the bar covers the form on a small phone.
        .dynamicTypeSize(...DynamicTypeSize.accessibility1)
    }
}

/// Who was marked, with Undo, and what is left to settle.
private struct QuickMarkResultView: View {
    let model: QuickMarkModel
    let close: () -> Void
    @Environment(\.dynamicTypeSize) private var typeSize
    @AccessibilityFocusState private var focusOnLead: Bool

    var body: some View {
        if let r = model.result {
            let left = r.problem == nil ? [] : model.left
            List {
                Section { lead(r, left) }
                if let already = r.already, !already.isEmpty {
                    names("\(already.count) already accounted for", entries(already))
                }
                let help = entries(r.matched).filter { $0.result == "help" }
                if !help.isEmpty { names("Left as Needs help", help) }
                if !r.lines.isEmpty {
                    Section("Not marked: \(r.lines.count) to check") {
                        ForEach(Array(r.lines.enumerated()), id: \.offset) { line($0.element) }
                    }
                }
            }
            .listStyle(.insetGrouped)
            .listSectionSpacing(.compact)
            .contentMargins(.top, 12, for: .scrollContent)
            .navigationTitle("What the list said")
            .navigationBarTitleDisplayMode(.inline)
            .noticeBar(model.check.session.notices)
            .safeAreaInset(edge: .bottom, spacing: 0) {
                ButtonRow {
                    Button("Read another") { model.readAnother() }
                        .buttonStyle(SecondaryButtonStyle())
                        .accessibilityIdentifier("quick-mark-another")
                    Button("Done", action: close)
                        .buttonStyle(PrimaryButtonStyle())
                        .accessibilityIdentifier("quick-mark-done")
                }
                .dynamicTypeSize(...DynamicTypeSize.accessibility1)
                .disabled(model.isSaving || model.isUndoing)
                .padding(.horizontal, 16)
                .padding(.vertical, 12)
                .background(.bar)
            }
            .onAppear { focusOnLead = true }
            // The check is loaded again now and then: it may say what a lost answer could not.
            .onChange(of: model.check.entries) { model.settle() }
        }
    }

    private func entries(_ ids: [Int]) -> [CheckEntry] { ids.compactMap(model.check.entry) }

    @ViewBuilder
    private func lead(_ r: QuickMarkModel.Result, _ left: [CheckEntry]) -> some View {
        VStack(alignment: .leading, spacing: 8) {
            let layout = typeSize.isAccessibilitySize ? AnyLayout(VStackLayout(alignment: .leading, spacing: 8)) : AnyLayout(HStackLayout(spacing: 12))
            layout {
                Text(title(r, left))
                    .font(.title3.bold())
                    .fixedSize(horizontal: false, vertical: true)
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .accessibilityAddTraits(.isHeader)
                    .accessibilityFocused($focusOnLead)
                    .accessibilityIdentifier("quick-mark-lead")
                if model.isSaving && left.isEmpty {
                    ProgressView()
                } else if !r.saved.isEmpty && !r.undone {
                    Button(model.isUndoing ? "Undoing…" : "Undo") { Task { await model.undo() } }
                        .buttonStyle(.bordered)
                        .controlSize(.large)
                        .disabled(model.isUndoing || model.isSaving)
                        .accessibilityIdentifier("quick-mark-undo")
                }
            }
            if !r.undone, !r.saved.isEmpty {
                Text(quickMarkNames(entries(r.saved.map(\.personId)))).foregroundStyle(.secondary).fixedSize(horizontal: false, vertical: true)
            } else if r.matched.isEmpty && r.lines.isEmpty {
                Text("No names could be read in that.").foregroundStyle(.secondary)
            }
            if let note = r.undoNote { Text(note).font(.subheadline).fixedSize(horizontal: false, vertical: true) }
        }
        .padding(.vertical, 4)
        if let problem = r.problem, !left.isEmpty {
            VStack(alignment: .leading, spacing: 8) {
                Text("\(left.count) found, not marked yet").font(.headline)
                Text(quickMarkNames(left)).foregroundStyle(.secondary).fixedSize(horizontal: false, vertical: true)
                Label(problem, systemImage: "exclamationmark.triangle.fill")
                    .font(.subheadline).foregroundStyle(Theme.danger)
                    .fixedSize(horizontal: false, vertical: true)
                    .accessibilityIdentifier("quick-mark-problem")
                Button(model.isSaving ? "Saving…" : "Mark \(left.count) accounted for") { Task { await model.save() } }
                    .buttonStyle(PrimaryButtonStyle())
                    .disabled(model.isSaving || model.isUndoing)
                    .accessibilityIdentifier("quick-mark-retry")
            }
            .padding(.vertical, 4)
        }
    }

    private func title(_ r: QuickMarkModel.Result, _ left: [CheckEntry]) -> String {
        if r.undone { return "Undone" }
        if !r.saved.isEmpty { return "\(r.saved.count) marked accounted for" }
        if !left.isEmpty { return r.unsure.isEmpty ? "Nobody marked yet" : "Not sure who was marked" }
        return model.isSaving ? "Marking \(model.left.count)…" : "Nobody new to mark"
    }

    private func names(_ title: String, _ entries: [CheckEntry]) -> some View {
        Section {
            VStack(alignment: .leading, spacing: 4) {
                Text(title).font(.subheadline.weight(.semibold))
                Text(quickMarkNames(entries)).font(.subheadline).foregroundStyle(.secondary).fixedSize(horizontal: false, vertical: true)
            }
            .accessibilityElement(children: .combine)
        }
    }

    /// Something on the list that marked nobody, and who it may be.
    private func line(_ l: QuickMarkLine) -> some View {
        VStack(alignment: .leading, spacing: 8) {
            VStack(alignment: .leading, spacing: 4) {
                Text("\u{201C}\(l.written)\u{201D}").font(.body.weight(.medium)).fixedSize(horizontal: false, vertical: true)
                Text(l.reason).font(.subheadline).foregroundStyle(.secondary).fixedSize(horizontal: false, vertical: true)
            }
            .accessibilityElement(children: .combine)
            ForEach(entries(l.candidates)) { e in
                if e.isDone {
                    Label("\(quickMarkNames([e])): \(e.result == "help" ? "needs help" : "accounted for")",
                          systemImage: e.result == "help" ? "exclamationmark.triangle" : "checkmark")
                        .font(.subheadline)
                        .foregroundStyle(e.result == "help" ? Theme.warning : Theme.done)
                        .fixedSize(horizontal: false, vertical: true)
                } else {
                    Button { Task { await model.markOne(e.personId) } } label: {
                        VStack(spacing: 2) {
                            Text(model.check.saving.contains(e.personId) ? "Saving…" : "Mark \(quickMarkNames([e]))")
                            if !e.unitName.isEmpty { Text(e.unitName).font(.subheadline.weight(.regular)).foregroundStyle(.secondary) }
                        }
                    }
                    .buttonStyle(SecondaryButtonStyle())
                    .disabled(model.isSaving || model.isUndoing || model.check.saving.contains(e.personId))
                    .accessibilityIdentifier("quick-mark-one-\(e.personId)")
                }
            }
        }
        .padding(.vertical, 4)
    }
}

/// The system camera, one photo. Nil when the leader backs out.
private struct CameraView: UIViewControllerRepresentable {
    let done: (UIImage?) -> Void

    func makeUIViewController(context: Context) -> UIImagePickerController {
        let camera = UIImagePickerController()
        camera.sourceType = .camera
        camera.delegate = context.coordinator
        return camera
    }

    func updateUIViewController(_ controller: UIImagePickerController, context: Context) {}
    func makeCoordinator() -> Coordinator { Coordinator(done: done) }

    final class Coordinator: NSObject, UIImagePickerControllerDelegate, UINavigationControllerDelegate {
        let done: (UIImage?) -> Void
        init(done: @escaping (UIImage?) -> Void) { self.done = done }

        func imagePickerController(_ picker: UIImagePickerController,
                                   didFinishPickingMediaWithInfo info: [UIImagePickerController.InfoKey: Any]) {
            done(info[.originalImage] as? UIImage)
        }

        func imagePickerControllerDidCancel(_ picker: UIImagePickerController) { done(nil) }
    }
}
