import Foundation
import JazzFFI
import XCTest

/// The text merge must give the same bytes on every platform (E2EE §5.7,
/// "Determinism"): jazz-ffi, as built for this platform (macOS, Linux, the
/// iOS simulator), reproduces merge-function version 1's frozen corpus,
/// `crates/jazz-text/fixtures/text_merge_vectors_v1.json`, vector for vector.
final class TextMergeCorpusTests: XCTestCase {
    struct Corpus: Decodable {
        let format: String
        let merge_fn: UInt32
        let default_budget: UInt64
        let vectors: [Vector]
    }

    struct Vector: Decodable {
        let name: String
        let format: String
        let base: String
        let held: String
        let sent: String
        let budget: UInt64?
        let result: String?
    }

    /// `JAZZ_TEXT_MERGE_CORPUS` where the tests run outside the repository
    /// (the mirror checks), else the repository's copy beside this file.
    func corpusURL() -> URL {
        if let path = ProcessInfo.processInfo.environment["JAZZ_TEXT_MERGE_CORPUS"] {
            return URL(fileURLWithPath: path)
        }
        return URL(fileURLWithPath: #filePath)
            .deletingLastPathComponent()  // JazzTests
            .deletingLastPathComponent()  // Tests
            .deletingLastPathComponent()  // jazz-swift
            .deletingLastPathComponent()  // packages
            .deletingLastPathComponent()  // repository
            .appendingPathComponent("crates/jazz-text/fixtures/text_merge_vectors_v1.json")
    }

    func testEveryPinnedTextMergeIsReproduced() throws {
        let corpus = try JSONDecoder().decode(Corpus.self, from: Data(contentsOf: corpusURL()))
        XCTAssertEqual(corpus.format, "jazz-text-merge-vectors-v1")
        XCTAssertGreaterThan(corpus.vectors.count, 1000)
        var mismatches: [String] = []
        for vector in corpus.vectors {
            let got = try internalTextMergeConformanceVector(
                mergeFn: corpus.merge_fn, format: vector.format, base: vector.base,
                held: vector.held, sent: vector.sent,
                budget: vector.budget ?? corpus.default_budget)
            // Bytes, not `String ==`, which treats canonically equivalent
            // text (`e\u{301}` and `é`) as equal.
            if got.map({ Array($0.utf8) }) != vector.result.map({ Array($0.utf8) }) {
                mismatches.append(vector.name)
            }
        }
        XCTAssertEqual(mismatches, [])
        // A version this build doesn't implement is refused, never merged.
        XCTAssertThrowsError(
            try internalTextMergeConformanceVector(
                mergeFn: 2, format: "plain", base: "a", held: "b", sent: "c", budget: 100))
    }
}
