import AppKit
import ImageIO
import Vision

func emit(_ value: [String: Any]) {
    let data = try! JSONSerialization.data(withJSONObject: value)
    FileHandle.standardOutput.write(data)
    FileHandle.standardOutput.write(Data([10]))
}

func recognize(_ handler: VNImageRequestHandler) throws -> String? {
    let request = VNRecognizeTextRequest()
    request.recognitionLevel = .accurate
    request.automaticallyDetectsLanguage = true
    do {
        try handler.perform([request])
    } catch {
        // Keep Vision's own error: its domain and code are what tell a host
        // why recognition failed (#2896).
        let cause = error as NSError
        let description = "Cannot read image: Vision failed: \(cause.domain) \(cause.code) \(cause.localizedDescription)"
        throw NSError(
            domain: "Vision",
            code: 1,
            userInfo: [NSLocalizedDescriptionKey: description, NSUnderlyingErrorKey: cause]
        )
    }
    let lines = (request.results ?? []).compactMap { $0.topCandidates(1).first?.string }
    return lines.isEmpty ? nil : lines.joined(separator: "\n")
}

// Vision lets about 16 to 18 processes of the Mac recognize text at once and
// refuses the next one with TextRecognition.CRImageReaderError 1, or, when
// several start together, with com.apple.Vision 11 over
// CRImageReaderErrorDomain -8 "Encounted error while setting up a network".
// The slot frees when another process ends, so the host waits and tries
// again (#7230, #7262). A ready helper reads while Vision is full, but one
// that idled 5 minutes while Vision was full can lose its place: then each of
// its reads gets the same refusal, also after other helpers end, while a new
// helper can get one (#8226). The refusal sits at a different depth of the
// NSUnderlyingError chain for each kind, so the whole chain is read.
func isRefusal(_ error: Error) -> Bool {
    var cause = (error as NSError).userInfo[NSUnderlyingErrorKey] as? NSError
    for _ in 0..<8 {
        guard let current = cause else { return false }
        switch (current.domain, current.code) {
        case ("TextRecognition.CRImageReaderError", 1), ("CRImageReaderErrorDomain", -8): return true
        default: cause = current.userInfo[NSUnderlyingErrorKey] as? NSError
        }
    }
    return false
}

// A parent that dies, even by SIGKILL, closes the read end of stdout, and macOS
// has no parent-death signal. The watch has its own thread, because the main
// thread can be in a warm-up that hangs (#3067). Stdin stays with the main
// thread: its end means "finish", so a clean close still gets its answers.
// poll on macOS reports no hang-up unless asked for POLLHUP, and answers
// POLLNVAL for a device such as a terminal, which must not end the worker.
Thread.detachNewThread {
    var answers = pollfd(fd: STDOUT_FILENO, events: Int16(POLLHUP), revents: 0)
    while poll(&answers, 1, -1) == -1 && errno == EINTR {}
    if answers.revents & Int16(POLLHUP) != 0 { _exit(0) }
}

// Exercise distinct recognition scripts before accepting files. English alone
// leaves first-use model work for the first multilingual attachments. A failed
// warm-up goes to stderr and exits 1, so the host reads why the worker ended,
// or 75 (EX_TEMPFAIL of sysexits.h) when Vision refuses it a place.
do {
    for text in ["Context Compiler", "صباح الخير", "नमस्ते दुनिया", "안녕하세요", "Доброе утро", "สวัสดีครับ", "你好世界", "こんにちは世界"] {
        try autoreleasepool {
            guard let bitmap = NSBitmapImageRep(bitmapDataPlanes: nil, pixelsWide: 640, pixelsHigh: 160, bitsPerSample: 8, samplesPerPixel: 4, hasAlpha: true, isPlanar: false, colorSpaceName: .deviceRGB, bytesPerRow: 0, bitsPerPixel: 0) else {
                throw NSError(domain: "Vision", code: 4, userInfo: [NSLocalizedDescriptionKey: "OCR warm-up could not draw its text"])
            }
            NSGraphicsContext.saveGraphicsState()
            NSGraphicsContext.current = NSGraphicsContext(bitmapImageRep: bitmap)
            NSColor.white.setFill()
            NSBezierPath(rect: NSRect(x: 0, y: 0, width: 640, height: 160)).fill()
            (text as NSString).draw(at: NSPoint(x: 20, y: 60), withAttributes: [.font: NSFont.systemFont(ofSize: 40), .foregroundColor: NSColor.black])
            NSGraphicsContext.restoreGraphicsState()
            // Use the production URL decoder. tmpfile is already unlinked, so
            // the OS also cleans it up if the host stops us during warm-up.
            guard let file = tmpfile() else {
                throw NSError(domain: NSPOSIXErrorDomain, code: Int(errno))
            }
            defer { fclose(file) }
            let handle = FileHandle(fileDescriptor: fileno(file))
            guard let png = bitmap.representation(using: .png, properties: [:]) else {
                throw NSError(domain: "Vision", code: 4, userInfo: [NSLocalizedDescriptionKey: "OCR warm-up could not draw its text"])
            }
            try handle.write(contentsOf: png)
            try handle.seek(toOffset: 0)
            let url = URL(fileURLWithPath: "/dev/fd/\(handle.fileDescriptor)")
            guard try recognize(VNImageRequestHandler(url: url)) == text else {
                throw NSError(domain: "Vision", code: 2, userInfo: [NSLocalizedDescriptionKey: "OCR warm-up did not recognize its text"])
            }
        }
    }
} catch {
    FileHandle.standardError.write(Data("\(error)\n".utf8))
    exit(isRefusal(error) ? EX_TEMPFAIL : 1)
}
emit(["ready": true])

while let line = readLine() {
    autoreleasepool {
        do {
            let request = try JSONDecoder().decode(Request.self, from: Data(line.utf8))
            let url = URL(fileURLWithPath: request.path)
            guard let source = CGImageSourceCreateWithURL(url as CFURL, nil),
                  let properties = CGImageSourceCopyPropertiesAtIndex(source, 0, nil) as? [CFString: Any] else {
                throw NSError(domain: "Vision", code: 3, userInfo: [NSLocalizedDescriptionKey: "Cannot read image"])
            }
            // Preserve the small-image guard and let Vision read the URL's
            // orientation and colour metadata, as the previous reader did.
            for key in [kCGImagePropertyPixelWidth, kCGImagePropertyPixelHeight] {
                if let size = properties[key] as? Int, size < 3 {
                    emit(["text": NSNull()])
                    return
                }
            }
            let text = try recognize(VNImageRequestHandler(url: url))
            emit(["text": text as Any? ?? NSNull()])
        } catch {
            // A helper that lost its place gave the same refusal to every read
            // for 14 minutes (#8226). So it ends as a refused warm-up does, and
            // the host waits and runs the read again on a new helper, which
            // gets a place or is refused in its warm-up.
            guard isRefusal(error) else {
                emit(["error": error.localizedDescription])
                return
            }
            FileHandle.standardError.write(Data("\(error.localizedDescription)\n".utf8))
            exit(EX_TEMPFAIL)
        }
    }
}

struct Request: Decodable { let path: String }
