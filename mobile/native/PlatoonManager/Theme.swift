import PlatoonCore
import SwiftUI

/// The web app's tokens (`--cp-*` in index.html, recorded in DESIGN.md) that
/// have no system equivalent. Surfaces, text and spacing are the system's.
enum Theme {
    static func dynamic(_ light: UInt32, _ dark: UInt32) -> Color {
        Color(uiColor: UIColor { $0.userInterfaceStyle == .dark ? UIColor(hex: dark) : UIColor(hex: light) })
    }

    /// `--cp-accent-text`: the label on an accent fill.
    static let onAccent = dynamic(0xffffff, 0x0b1622)
    /// `--cp-accent-soft`: a quiet fill behind an accent glyph.
    static let accentSoft = dynamic(0xeaf4fc, 0x16283c)
    /// `--cp-green` / `--cp-st-present`: done.
    static let done = dynamic(0x1f7a3d, 0x6fcf8e)
    /// Unaccounted and failures: danger text that passes on its own tint.
    static let danger = dynamic(0xb42318, 0xf07a72)
    static let dangerSoft = dynamic(0xfcecec, 0x2e1a1a)
    static let warning = dynamic(0x8a5300, 0xe6b85c)
    static let warningSoft = dynamic(0xfdf2dc, 0x2c2210)

    /// `--cp-st-<status>` text on `--cp-st-<status>-bg`.
    static func badge(_ status: String) -> (text: Color, fill: Color) {
        switch status {
        case "present": return (dynamic(0x1f7a3d, 0x6fcf8e), dynamic(0xe8f5ec, 0x15291c))
        case "tdy": return (dynamic(0x1a5fb4, 0x7ab4ee), dynamic(0xe8f1fc, 0x15263a))
        case "leave": return (dynamic(0x8a5300, 0xe6b85c), dynamic(0xfdf2dc, 0x2c2210))
        case "pass": return (dynamic(0x0b6e79, 0x5ccbd6), dynamic(0xe2f4f5, 0x0f2a2d))
        case "late": return (dynamic(0xb3400d, 0xf39a62), dynamic(0xfdeee4, 0x33200f))
        case "excused": return (dynamic(0x6a45b0, 0xb8a3ee), dynamic(0xf1ecfa, 0x241d36))
        case "ftr": return (dynamic(0xffffff, 0x1a0503), dynamic(0xb42318, 0xf07a72))
        case "scheduled": return (dynamic(0xa0266f, 0xec8fc6), dynamic(0xfbe9f3, 0x321527))
        case "unaccounted": return (danger, dangerSoft)
        // A full accountability check: reached, needs assistance.
        case "help": return (warning, warningSoft)
        default: return (dynamic(0x4b5563, 0xb4bec9), dynamic(0xeef0f3, 0x232a33))
        }
    }

    static func symbol(_ status: String) -> String {
        switch status {
        case "present": return "checkmark.circle"
        case "tdy": return "airplane"
        case "leave": return "house"
        case "pass": return "car"
        case "late": return "clock"
        case "excused": return "cross.case"
        case "ftr": return "exclamationmark.triangle"
        default: return "ellipsis.circle"
        }
    }
}

private extension UIColor {
    convenience init(hex: UInt32) {
        self.init(red: CGFloat((hex >> 16) & 0xff) / 255, green: CGFloat((hex >> 8) & 0xff) / 255,
                  blue: CGFloat(hex & 0xff) / 255, alpha: 1)
    }
}

/// A word on its own tint. The word carries the meaning; the colour only helps.
struct Badge: View {
    let text: String
    let style: String

    init(_ text: String, style: String) {
        self.text = text
        self.style = style
    }

    init(status: String) { self.init(statusLabel(status), style: status) }

    var body: some View {
        let colors = Theme.badge(style)
        Text(text)
            .font(.caption.weight(.semibold))
            .foregroundStyle(colors.text)
            .padding(.horizontal, 8)
            .padding(.vertical, 3)
            .background(colors.fill, in: Capsule())
            .fixedSize(horizontal: false, vertical: true)
    }
}

/// The screen's one primary action: full width, thumb sized.
struct PrimaryButtonStyle: ButtonStyle {
    @Environment(\.isEnabled) private var isEnabled

    func makeBody(configuration: Configuration) -> some View {
        configuration.label
            .font(.headline)
            .multilineTextAlignment(.center)
            // Not a faded accent: white on pale blue can't be read, and what the
            // button is waiting for is on it.
            .foregroundStyle(isEnabled ? Theme.onAccent : Color.secondary)
            .padding(.horizontal, 12)
            .padding(.vertical, 8)
            .frame(maxWidth: .infinity, minHeight: 50)
            .background(isEnabled ? Color.accentColor.opacity(configuration.isPressed ? 0.8 : 1) : Color(uiColor: .secondarySystemFill),
                        in: RoundedRectangle(cornerRadius: 12))
            .contentShape(Rectangle())
    }
}

/// The way beside the primary one: same size, quiet fill.
struct SecondaryButtonStyle: ButtonStyle {
    @Environment(\.isEnabled) private var isEnabled

    func makeBody(configuration: Configuration) -> some View {
        configuration.label
            .font(.headline)
            .multilineTextAlignment(.center)
            .foregroundStyle(Color.primary)
            .padding(.horizontal, 12)
            .padding(.vertical, 8)
            .frame(maxWidth: .infinity, minHeight: 50)
            .background(Color(uiColor: configuration.isPressed ? .systemFill : .tertiarySystemFill),
                        in: RoundedRectangle(cornerRadius: 12))
            .opacity(isEnabled ? 1 : 0.55)
            .contentShape(Rectangle())
    }
}

/// Two or more buttons side by side, stacked at the accessibility text sizes.
struct ButtonRow<Content: View>: View {
    @ViewBuilder let content: () -> Content
    @Environment(\.dynamicTypeSize) private var typeSize

    var body: some View {
        let layout = typeSize.isAccessibilitySize ? AnyLayout(VStackLayout(spacing: 12)) : AnyLayout(HStackLayout(spacing: 12))
        layout { content() }
    }
}

/// How much of a unit is accounted for. Decorative beside the number it draws.
struct AccountedBar: View {
    let percent: Int
    let done: Bool

    var body: some View {
        ProgressView(value: Double(min(max(percent, 0), 100)), total: 100)
            .tint(done ? Theme.done : Color.accentColor)
            .accessibilityHidden(true)
    }
}

/// Tappable words that wrap to as many columns as fit, one at large text.
struct ChoiceGrid<Item: Hashable, Label: View>: View {
    let items: [Item]
    let isSelected: (Item) -> Bool
    let choose: (Item) -> Void
    @ScaledMetric(relativeTo: .body) var minimum: CGFloat = 96
    @ViewBuilder let label: (Item) -> Label

    var body: some View {
        LazyVGrid(columns: [GridItem(.adaptive(minimum: min(minimum, 260)), spacing: 8)], spacing: 8) {
            ForEach(items, id: \.self) { item in
                let on = isSelected(item)
                Button { choose(item) } label: {
                    label(item)
                        .frame(maxWidth: .infinity, minHeight: 44)
                        .padding(.horizontal, 6)
                        .foregroundStyle(on ? Theme.onAccent : Color.primary)
                        .background(on ? Color.accentColor : Color(uiColor: .tertiarySystemFill),
                                    in: RoundedRectangle(cornerRadius: 10))
                        .contentShape(Rectangle())
                }
                .buttonStyle(.plain)
                .accessibilityAddTraits(on ? .isSelected : [])
            }
        }
    }
}
