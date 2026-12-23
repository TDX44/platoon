# Platoon Manager for iOS

The app is **[`native/`](native/)**: SwiftUI, bundle ID `com.platoonmanager.app`.
How to build, test and upload it is in [`native/README.md`](native/README.md);
what it does and why is in [`NATIVE_PLAN.md`](NATIVE_PLAN.md).

## The app before it

Up to build 8 the app was a Capacitor shell: the website in a full-screen web
view. Its Xcode project was deleted once the native app had replaced it (see the
git history of `mobile/ios/`). TestFlight builds stop working 90 days after their
upload, and every shell build was uploaded before native build 9 (2026-12-22), so
**none can still run after 2027-03-22**.

Until then the website and server keep what the shell needs. After that date it
can all go, in one change, with `tests/test_native_signin.py`:

- **How it is recognised.** The shell's user agent ends in `PlatoonManagerApp/1`;
  `index.html` sets `NATIVE_APP` and `html.native-app` from that.
- **Google sign-in.** Google refuses to sign anyone in inside an embedded web
  view, so "Continue with Google" opens `/?native-signin=<nonce>` in an in-app
  Safari sheet. Signed in there, the page calls `POST /api/auth/native-ticket`,
  which asks Clerk for a 60-second, single-use sign-in token for that same
  account, and goes to `platoonmanager://signin?ticket=…&nonce=…`. The shell
  checks that the nonce is its own and signs in with Clerk's `ticket` strategy.
- **Billing.** Hidden under `html.native-app`, because Apple requires in-app
  purchase for a subscription sold inside an app.

The native app uses none of this: it signs in with Clerk's iOS SDK and calls the
API with a bearer token.
