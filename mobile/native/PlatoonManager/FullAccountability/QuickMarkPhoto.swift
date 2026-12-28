import CoreGraphics
import Foundation
import ImageIO
import PlatoonCore
import UniformTypeIdentifiers

/// `quickMarkJpeg()`: a photo made small enough to send on a weak signal. It is
/// drawn again, so nothing the camera wrote beside the picture (where and when it
/// was taken) goes along.
enum QuickMarkPhoto {
    struct NotAnImage: Error {}

    /// Nil when it can't be made small enough. Throws if it is no image.
    static func jpeg(from data: Data, sides: [Int] = QUICK_MARK_SIDES, limit: Int = QUICK_MARK_MAX_BYTES) throws -> Data? {
        guard let source = CGImageSourceCreateWithData(data as CFData, [kCGImageSourceShouldCache: false] as CFDictionary),
              let info = CGImageSourceCopyPropertiesAtIndex(source, 0, nil) as? [CFString: Any],
              let width = info[kCGImagePropertyPixelWidth] as? Int, let height = info[kCGImagePropertyPixelHeight] as? Int,
              width > 0, height > 0 else { throw NotAnImage() }
        for side in sides {
            // Scaled while it is read: a 48 megapixel photo never sits in memory whole.
            guard let image = CGImageSourceCreateThumbnailAtIndex(source, 0, [
                kCGImageSourceCreateThumbnailFromImageAlways: true,
                kCGImageSourceCreateThumbnailWithTransform: true,   // the right way up
                kCGImageSourceThumbnailMaxPixelSize: min(side, max(width, height)),
            ] as CFDictionary) else { throw NotAnImage() }
            if let small = encode(image), small.count <= limit { return small }
        }
        return nil
    }

    private static func encode(_ image: CGImage) -> Data? {
        guard let space = CGColorSpace(name: CGColorSpace.sRGB),
              let context = CGContext(data: nil, width: image.width, height: image.height, bitsPerComponent: 8, bytesPerRow: 0,
                                      space: space, bitmapInfo: CGImageAlphaInfo.noneSkipLast.rawValue) else { return nil }
        let box = CGRect(x: 0, y: 0, width: image.width, height: image.height)
        context.setFillColor(CGColor(srgbRed: 1, green: 1, blue: 1, alpha: 1))   // a transparent PNG would turn black
        context.fill(box)
        context.draw(image, in: box)
        let out = NSMutableData()
        guard let drawn = context.makeImage(),
              let to = CGImageDestinationCreateWithData(out, UTType.jpeg.identifier as CFString, 1, nil) else { return nil }
        CGImageDestinationAddImage(to, drawn, [kCGImageDestinationLossyCompressionQuality: 0.85] as CFDictionary)
        return CGImageDestinationFinalize(to) ? out as Data : nil
    }
}
