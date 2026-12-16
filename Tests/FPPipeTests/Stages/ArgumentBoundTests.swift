// Exit tests start a process, which only macOS and Linux let them do here.
#if os(macOS) || os(Linux)

import FPPipe
import Testing

// A stage argument below its lower bound stops the program, as the docs say.
// Each case runs in a process of its own (an exit test), so each bound gets
// only the value just below it, not drawn values. A check that stops at that
// value stops at every lower one. The property tests draw the values at and
// above each bound.

private struct E: Error {}

/// A stage that takes a count of elements, which must be 0 or more.
enum CountedStage: String, Codable, CaseIterable, Sendable {
    case take, drop

    func make(count: Int) {
        switch self {
            case .take: _ = Take(count)
            case .drop: _ = Drop(count)
        }
    }
}

/// A stage that takes a `bufferSize`, which must be 1 or more.
enum BufferedStage: String, Codable, CaseIterable, Sendable {
    case flatMapSequence, flatMapAsyncSequence

    func make(bufferSize: Int) {
        switch self {
            case .flatMapSequence:
                _ = FlatMapSequence(bufferSize: bufferSize) { (v: Int) in [v] }
            case .flatMapAsyncSequence:
                _ = FlatMapAsyncSequence(bufferSize: bufferSize) { (_: Int) in
                    AsyncStream<Int> { $0.finish() }
                }
        }
    }
}

/// A stage that takes `concurrency`, which must be 1 or more, and
/// `bufferLimit`, which must be 0 or more.
enum ConcurrentStage: String, Codable, CaseIterable, Sendable {
    case map, filter, compactMap, flatMap, alt, flatMapError, getOrElse, match, matchValue
    case matchError

    func make(concurrency c: Int = 1, bufferLimit b: Int = .max) {
        switch self {
            case .map: _ = AsyncMap(concurrency: c, bufferLimit: b) { (v: Int) in v }
            case .filter: _ = AsyncFilter(concurrency: c, bufferLimit: b) { (v: Int) in v > 0 }
            case .compactMap:
                _ = AsyncCompactMap(concurrency: c, bufferLimit: b) { (v: Int) in Optional(v) }
            case .flatMap:
                _ = AsyncFlatMap(concurrency: c, bufferLimit: b) { (v: Int) in
                    Result<Int, E>.success(v)
                }
            case .alt: _ = AsyncAlt(concurrency: c, bufferLimit: b) { Result<Int, E>.success(0) }
            case .flatMapError:
                _ = AsyncFlatMapError(concurrency: c, bufferLimit: b) { (_: E) in
                    Result<Int, E>.success(0)
                }
            case .getOrElse: _ = AsyncGetOrElse(concurrency: c, bufferLimit: b) { (_: E) in 0 }
            case .match:
                _ = AsyncMatch(
                    concurrency: c,
                    bufferLimit: b,
                    onSuccess: { (v: Int) in v },
                    onFailure: { (_: E) in 0 }
                )
            case .matchValue:
                _ = AsyncMatch(
                    0,
                    concurrency: c,
                    bufferLimit: b,
                    then: { Result<Int, E>.success(1) }
                )
            case .matchError:
                _ = AsyncMatchError(E.self, concurrency: c, bufferLimit: b) { (_: E) in
                    Result<Int, E>.success(0)
                }
        }
    }
}

// One process at a time: dozens at once slow the timing tests that run
// beside them.
@Suite("Argument bounds", .serialized)
struct ArgumentBoundTests {
    @Test(arguments: CountedStage.allCases)
    func countsBelowZeroStopTheProgram(stage: CountedStage) async {
        await #expect(processExitsWith: .failure) { [stage] in
            stage.make(count: -1)
        }
    }

    @Test(arguments: BufferedStage.allCases)
    func bufferSizesBelowOneStopTheProgram(stage: BufferedStage) async {
        await #expect(processExitsWith: .failure) { [stage] in
            stage.make(bufferSize: 0)
        }
    }

    @Test(arguments: ConcurrentStage.allCases)
    func concurrencyBelowOneStopsTheProgram(stage: ConcurrentStage) async {
        await #expect(processExitsWith: .failure) { [stage] in
            stage.make(concurrency: 0)
        }
    }

    @Test(arguments: ConcurrentStage.allCases)
    func bufferLimitsBelowZeroStopTheProgram(stage: ConcurrentStage) async {
        await #expect(processExitsWith: .failure) { [stage] in
            stage.make(bufferLimit: -1)
        }
    }
}

#endif
