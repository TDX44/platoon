import AuthenticationServices
import ClerkKit
import SwiftUI

/// Email + password, and Continue with Google, through ClerkKit's custom-flow
/// API. A sign-in that needs a second step (a code emailed to confirm a new
/// device, or a second factor) gets one code screen; anything rarer is sent to
/// the website for Phase 0.
struct SignInView: View {
    @Environment(SessionModel.self) private var session

    private enum Step {
        case credentials
        /// A code to enter; `emailed` says whether one was just sent.
        case code(SignIn.MfaType, emailed: Bool)
    }

    @State private var step: Step = .credentials
    @State private var email = ""
    @State private var password = ""
    @State private var code = ""
    @State private var busy = false
    @State private var errorMessage: String?
    /// Google's 20 pt logo, growing with the text beside it.
    @ScaledMetric private var googleLogoSize: CGFloat = 20

    var body: some View {
        NavigationStack {
            Form {
                switch step {
                case .credentials:
                    credentialsSections
                case .code(let type, let emailed):
                    codeSections(type: type, emailed: emailed)
                }
            }
            .navigationTitle("Platoon Manager")
            .disabled(busy)
            .overlay {
                if busy { ProgressView().controlSize(.large) }
            }
        }
    }

    // MARK: - Steps

    /// What went wrong, right above the button that was tapped. At the end of
    /// the form it was off screen at the accessibility text sizes.
    @ViewBuilder
    private var messageSections: some View {
        // Set by SessionModel when it signed the user out on its own
        // (the server refused the session Clerk had just issued).
        if let notice = session.notice {
            Section {
                Label(notice, systemImage: "exclamationmark.octagon.fill")
                    .foregroundStyle(.orange)
            }
        }

        if let errorMessage {
            Section {
                Label(errorMessage, systemImage: "exclamationmark.triangle.fill")
                    .foregroundStyle(.red)
            }
        }
    }

    @ViewBuilder
    private var credentialsSections: some View {
        Section {
            TextField("Email address", text: $email)
                .textContentType(.username)
                .keyboardType(.emailAddress)
                .textInputAutocapitalization(.never)
                .autocorrectionDisabled()
            SecureField("Password", text: $password)
                .textContentType(.password)
                .onSubmit { Task { await signInWithPassword() } }
        } header: {
            Text("Sign in")
        }

        messageSections

        Section {
            Button {
                Task { await signInWithPassword() }
            } label: {
                Text("Sign in").frame(maxWidth: .infinity)
            }
            .disabled(email.trimmingCharacters(in: .whitespaces).isEmpty || password.isEmpty)
        }

        Section {
            Button {
                Task { await signInWithGoogle() }
            } label: {
                // Google's branding rules: its own "G" (from its sign-in
                // assets, never recoloured) beside neutral text.
                HStack(spacing: 12) {
                    Image("GoogleG")
                        .resizable()
                        .frame(width: googleLogoSize, height: googleLogoSize)
                        .accessibilityHidden(true)
                    Text("Continue with Google")
                        .foregroundStyle(Color.primary)
                }
                .frame(maxWidth: .infinity)
            }
        }

        // App Review 3.1.1: words, not a link into the site (which would show
        // billing and pricing in SFSafariViewController).
        Section {
            VStack(alignment: .leading, spacing: 8) {
                Text("New? Create your account at app.platoonmanager.com on a computer.")
                Text("Forgot your password? Reset it on the sign-in page there.")
            }
            .font(.footnote)
            .foregroundStyle(.secondary)
        }
    }

    @ViewBuilder
    private func codeSections(type: SignIn.MfaType, emailed: Bool) -> some View {
        Section {
            TextField("Code", text: $code)
                .textContentType(.oneTimeCode)
                .keyboardType(.numberPad)
        } header: {
            Text("Verification code")
        } footer: {
            Text(emailed
                 ? "We emailed you a code to confirm it's you. Enter it here."
                 : "Enter the code from your authenticator app.")
        }

        messageSections

        Section {
            Button {
                Task { await verify(type: type) }
            } label: {
                Text("Verify").frame(maxWidth: .infinity)
            }
            .disabled(code.trimmingCharacters(in: .whitespaces).isEmpty)

            Button("Back", role: .cancel) {
                code = ""
                errorMessage = nil
                step = .credentials
            }
        }
    }

    // MARK: - Clerk calls

    private func signInWithPassword() async {
        let identifier = email.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !identifier.isEmpty, !password.isEmpty else { return }
        await run {
            let signIn = try await Clerk.shared.auth.signInWithPassword(identifier: identifier, password: password)
            try await advance(signIn)
        }
    }

    private func signInWithGoogle() async {
        await run {
            // ASWebAuthenticationSession; Google allows it, unlike a web view.
            let result = try await Clerk.shared.auth.signInWithOAuth(provider: .google)
            switch result {
            case .signIn(let signIn):
                try await advance(signIn)
            case .signUp(let signUp):
                // A Google account new to Clerk is transferred to a sign-up.
                if signUp.status == .complete {
                    await finish()
                } else {
                    errorMessage = "Finish creating your account at app.platoonmanager.com on a computer, then sign in here."
                }
            }
        }
    }

    private func verify(type: SignIn.MfaType) async {
        let entered = code.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !entered.isEmpty else { return }
        await run {
            guard let signIn = Clerk.shared.auth.currentSignIn else {
                step = .credentials
                errorMessage = "That sign-in expired. Start again."
                return
            }
            let updated = try await signIn.verifyMfaCode(entered, type: type)
            try await advance(updated)
        }
    }

    /// Moves on from whatever state Clerk left the sign-in in.
    private func advance(_ signIn: SignIn) async throws {
        switch signIn.status {
        case .complete:
            await finish()
        case .needsClientTrust, .needsSecondFactor:
            let factors = signIn.supportedSecondFactors ?? []
            if signIn.status == .needsSecondFactor, factors.contains(where: { $0.strategy == .totp }) {
                code = ""
                step = .code(.totp, emailed: false)
            } else if factors.contains(where: { $0.strategy == .emailCode }) {
                try await signIn.sendMfaEmailCode()
                code = ""
                step = .code(.emailCode, emailed: true)
            } else {
                errorMessage = "This account needs a sign-in step the app doesn't support yet. Sign in at app.platoonmanager.com on a computer."
            }
        default:
            errorMessage = "This account needs a sign-in step the app doesn't support yet. Sign in at app.platoonmanager.com on a computer."
        }
    }

    private func finish() async {
        password = ""
        code = ""
        step = .credentials
        await session.didSignIn()
    }

    /// Runs one Clerk call with the spinner up and its error shown.
    private func run(_ work: () async throws -> Void) async {
        busy = true
        errorMessage = nil
        session.clearNotice()
        defer { busy = false }
        do {
            try await work()
        } catch is CancellationError {
            // ClerkKit's own cancel (WebAuthentication throws this).
        } catch let error as ASWebAuthenticationSessionError where error.code == .canceledLogin {
            // The user closed the Google sheet.
        } catch let error as ClerkAPIError {
            errorMessage = error.longMessage ?? error.message ?? error.localizedDescription
        } catch {
            errorMessage = error.localizedDescription
        }
    }
}
