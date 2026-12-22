import Foundation

/// Build-time configuration, read from Info.plist. The values are set as build
/// settings in project.yml (CLERK_PUBLISHABLE_KEY, API_BASE_URL) and nowhere in
/// Swift, so a key change never needs a code change.
enum AppConfig {
    /// The Clerk publishable key, or nil while project.yml still holds the
    /// placeholder. A nil key shows the "not configured" screen: configuring
    /// Clerk with a bad key is an assertion failure inside ClerkKit.
    static let clerkPublishableKey: String? = {
        guard let raw = Bundle.main.object(forInfoDictionaryKey: "CLERK_PUBLISHABLE_KEY") as? String else {
            return nil
        }
        let key = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        guard key.hasPrefix("pk_"), !key.contains("REPLACE_ME") else { return nil }
        return key
    }()

    /// Where the API lives. Only an https URL is accepted; anything else falls
    /// back to production rather than talking to a server over plain HTTP.
    static let apiBaseURL: URL = {
        if let raw = Bundle.main.object(forInfoDictionaryKey: "API_BASE_URL") as? String,
           let url = URL(string: raw.trimmingCharacters(in: .whitespacesAndNewlines)),
           url.scheme == "https", url.host != nil {
            return url
        }
        return productionURL
    }()

    private static let productionURL = URL(string: "https://app.platoonmanager.com")!
}
