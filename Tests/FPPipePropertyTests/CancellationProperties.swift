// Hegel runs on macOS and Linux only; see Package.swift.
#if os(macOS) || os(Linux)

import FPPipe
import HegelTesting
import Synchronization
import Testing

extension PipeProperties {
    /// Cancelling the reading task at any point stops the pipe within the
    /// stall limit: a read that starts after the cancel gives nothing, what
    /// the reads before it gave is what the model gives, and with no cancel
    /// the pipe gives it all.
    ///
    /// The cancel lands on a drawn checkpoint: the source reading an
    /// element, a stage's side effect, in a concurrent stage's worker too,
    /// or the reader getting an element. The run before the cancel, or a
    /// run with no cancel, has a stall limit too: every checkpoint and every
    /// closure starting or ending is progress.
    @Test
    func cancellingTheReaderStopsThePipe() async throws {
        try await property(
            examples: Self.cancelledBeforeReading,
            reaching: [Reach.cancelledMidway]
        ) { tc in
            let policy = try tc.draw(PipeGen.policy, named: "policy")
            let spec = try tc.draw(PipeGen.spec(policy), named: "pipe")
            let all = drained(spec.input, spec.stages)
            // Every source read and side effect is one the model could
            // cause (`expectPlausibleLog`), and the reader gets at most what
            // the model gives: the real number of checkpoints.
            let checkpoints = everyEffect(spec.input, spec.stages).count + all.count
            let run = try await tc.withRandomCancellation(
                checkpoints: 0...checkpoints,
                endsWithin: stallLimit,
                stallsAfter: stallLimit
            ) { cancellation in
                let log = Log(
                    onEntry: { cancellation.checkpoint($0) },
                    onProgress: { cancellation.beat() }
                )
                var iterator = spec.pipe(log: log).makeAsyncIterator()
                var got: [Element] = []
                var after: [Element] = []
                while true {
                    let cancelled = Task.isCancelled
                    guard let element = await iterator.next() else { break }
                    if cancelled {
                        after.append(element)
                    } else {
                        got.append(element)
                        cancellation.checkpoint("reader got \(got.count)")
                    }
                }
                return (got, after)
            }
            let (got, after) = run.value
            let unordered = spec.stages.contains(where: \.isUnordered)
            if unordered {
                #expect(isSubmultiset(got + after, of: all))
            } else {
                #expect(got + after == Array(all.prefix(got.count + after.count)))
            }
            #expect(after.isEmpty, "the pipe gave \(after) after it was cancelled")
            if run.cancelledAt == nil {
                if unordered {
                    #expect(counts(got) == counts(all), "the pipe stopped early")
                } else {
                    #expect(got == all, "the pipe stopped early")
                }
            }

            if run.cancelledAt != nil, got.count < all.count {
                try tc.event(Reach.cancelledMidway)
            }
        }
    }

    /// `FailOnCancellation` at the end of any pipe ends a cancelled pipe
    /// with one failure: the reader gets part of what the pipe gives, then
    /// the failure, then nothing. With no cancel, or a cancel after the
    /// pipe ended, it gives everything and no failure.
    ///
    /// The cancel lands on a drawn checkpoint, as in
    /// `cancellingTheReaderStopsThePipe`: the reader getting its last
    /// element is one, so a cancel that comes just as the pipe ends is too.
    ///
    /// The stage checks for a cancel before each read and when the pipe
    /// before it ends. So a read that starts after the cancel gives the
    /// failure. With nothing concurrent, every checkpoint comes before the
    /// last read returns, so every cancel gives the failure.
    @Test
    func failOnCancellationEndsACancelledPipe() async throws {
        try await property(
            examples: Self.cancelledBeforeReading,
            reaching: [Reach.failedMidway, Reach.failedAtTheEnd]
        ) { tc in
            let policy = try tc.draw(PipeGen.policy, named: "policy")
            let spec = try tc.draw(PipeGen.spec(policy), named: "pipe")
            let all = drained(spec.input, spec.stages)
            let checkpoints = everyEffect(spec.input, spec.stages).count + all.count
            let run = try await tc.withRandomCancellation(
                checkpoints: 0...checkpoints,
                endsWithin: stallLimit,
                stallsAfter: stallLimit
            ) { cancellation in
                let log = Log(
                    onEntry: { cancellation.checkpoint($0) },
                    onProgress: { cancellation.beat() }
                )
                let upstream = spec.pipe(log: log)
                // Its own error type, so the cancel's failure can't be one
                // the pipe gives.
                let pipe = Pipe<Int, Outcome> {
                    FromResult(upstream)
                    MapError { (fail: Fail) in Outcome.pipe(fail) }
                    FailOnCancellation(Outcome.cancelled)
                }
                var iterator = pipe.makeAsyncIterator()
                var got: [Result<Int, Outcome>] = []
                var readAfterCancel = false
                while true {
                    readAfterCancel = readAfterCancel || Task.isCancelled
                    guard let element = await iterator.next() else { break }
                    got.append(element)
                    cancellation.checkpoint("reader got \(got.count)")
                }
                return (got, readAfterCancel)
            }
            let (got, readAfterCancel) = run.value
            let failed = got.last == .failure(.cancelled)
            let elements = (failed ? got.dropLast() : got[...]).map { element in
                element.mapError { outcome -> Fail in
                    guard case .pipe(let fail) = outcome else { return Fail(code: .min) }
                    return fail
                }
            }
            #expect(
                !got.dropLast().contains(.failure(.cancelled)),
                "the cancel's failure came before the end: \(got)"
            )
            if run.cancelledAt == nil {
                #expect(!failed, "the pipe failed with no cancel")
            }
            if readAfterCancel {
                #expect(failed, "a read started after the cancel, and the pipe gave no failure")
            }
            if run.cancelledAt != nil, !spec.stages.contains(where: \.isConcurrent) {
                #expect(failed, "the pipe was cancelled before it ended, and gave no failure")
            }

            let unordered = spec.stages.contains(where: \.isUnordered)
            if unordered {
                #expect(isSubmultiset(elements, of: all))
            } else {
                #expect(elements == Array(all.prefix(elements.count)))
            }
            // Without the failure, the reader got everything.
            if !failed {
                if unordered {
                    #expect(counts(elements) == counts(all), "the pipe stopped early")
                } else {
                    #expect(elements == all, "the pipe stopped early")
                }
            }

            if failed {
                try tc.event(elements.count < all.count ? Reach.failedMidway : Reach.failedAtTheEnd)
            }
        }
    }

    /// The bug fixed in 3ad345c: a source read on after the reading task was
    /// cancelled. One element, from each kind of source, and a cancel before
    /// the reader reads it.
    static let cancelledBeforeReading: [Example] = SourceKind.allCases.map { source in
        [
            "policy": PipePolicy(failureRate: 0.5, ops: nil, asyncRate: 0.5, tight: false),
            "pipe": PipeSpec(input: [.success(0)], stages: [], source: source),
            "cancelAfter": Int?(0),
        ]
    }

    /// When the reader stops early, because it has what it wants or because
    /// its task is cancelled, every hang a stage started is cancelled, and
    /// the reader does not wait for them to end.
    ///
    /// A stage that hangs on the values a drawn modulus picks goes anywhere
    /// in the pipe. The hang is in the closure of a concurrent `AsyncMap`,
    /// or in the inner sequence of a `FlatMapAsyncSequence` that reads
    /// ahead, where the stage's own reading task runs it. A hang ends when
    /// its task is cancelled. A stubborn one, like a loop that never checks
    /// for cancellation, ends only after the test case has checked the
    /// reader ended, so a reader that waited for it would never end.
    ///
    /// The reader takes at most the elements it surely gets without waiting
    /// on a hang, then stops; a drawn cancel may stop it sooner. Meanwhile
    /// the stage reads ahead, so it may have started hangs the reader never
    /// waits for, and the cancel has to reach them through the stages after
    /// it.
    ///
    /// An unordered `AsyncMap` before `Take`, `Drop` or an `Until` stage
    /// leaves no count the reader surely gets: which elements those keep
    /// depends on which finish first. There the reader reads until a hang
    /// starts or the pipe ends, and then cancels its read.
    @Test
    func stoppingTheReaderCancelsItsWork() async throws {
        try await property(
            examples: Self.unorderedBeforeUntil,
            reaching: [
                Reach.leftHanging, Reach.cancelledWhileHanging, Reach.stoppedWhileHanging,
                Reach.hungBehindStages, Reach.endedBeforeItsWork, Reach.hungReadingAhead,
                Reach.hungBeforeACut,
            ]
        ) { tc in
            let setup = try HangingPipe.draw(tc)
            let probe = CancellationProbe()
            let stubborn = StubbornWork()
            defer { stubborn.release() }
            let started: @Sendable () -> Int = { probe.started + stubborn.started }
            let run = try await tc.withRandomCancellation(
                checkpoints: 0...(setup.mostRead + setup.hangs),
                endsWithin: stallLimit,
                stallsAfter: stallLimit
            ) { cancellation in
                await setup.read(
                    cancellation: cancellation,
                    started: started,
                    hang: {
                        if setup.stubborn {
                            await stubborn.run()
                        } else {
                            await probe.hang(atMost: stallLimit)
                        }
                    }
                )
            }
            // The reader has ended, and no stubborn hang can have.
            let leftRunning = stubborn.running
            if let wanted = setup.wanted {
                #expect(
                    run.cancelledAt != nil || run.value == wanted,
                    "the reader got \(run.value) of the \(wanted) elements it surely gets"
                )
            }
            // Each hang counts as cancelled as the cancel is made, but an
            // ordered stage, or a stage behind others, makes its cancel from
            // a detached task, which may run a little after the reader
            // returns, as the Readme's "Cancellation" section allows. A hang
            // left running stalls here. While shrinking a stall, Hegel
            // shortens the limit, so a failing case stays cheap.
            tc.note("hangs started: \(started()), left running: \(leftRunning)")
            _ = try await tc.withStallDetection(after: .seconds(2)) { _ in
                while probe.uncancelled > 0 || stubborn.uncancelled > 0 {
                    try await Task.sleep(for: .milliseconds(1))
                }
            }

            if setup.hangs > 0 { try tc.event("a value upstream hangs") }
            if started() > 0 {
                try tc.event(Reach.leftHanging)
                // The reader that reads until a hang starts always cancels.
                let stopped = run.cancelledAt == nil && setup.wanted != nil
                try tc.event(stopped ? Reach.stoppedWhileHanging : Reach.cancelledWhileHanging)
                if setup.position < setup.spec.stages.count { try tc.event(Reach.hungBehindStages) }
                if case .readAhead = setup.stage { try tc.event(Reach.hungReadingAhead) }
                if setup.wanted == nil { try tc.event(Reach.hungBeforeACut) }
            }
            if leftRunning > 0 { try tc.event(Reach.endedBeforeItsWork) }
        }
    }

    /// The case the nightly run found once `UntilFailure` was a drawn stage:
    /// an unordered hanging stage before it. The failure runs no closure, so
    /// it can come out before the 1, and `UntilFailure` then ends the pipe
    /// after one element, where the model, in source order, counts two. The
    /// reader got 1 of the 2 it surely got by that count. The stages were
    /// right and the count was wrong: there no count is sure, so the reader
    /// now reads until a hang starts or the pipe ends.
    static let unorderedBeforeUntil: [Example] = [
        [
            "policy": PipePolicy(failureRate: 0.5, ops: [7, 1, 11], asyncRate: 0.0, tight: true),
            "pipe": PipeSpec(
                input: [.success(1), .failure(Fail(code: 0))],
                stages: [Stage(op: .untilFailure, async: nil, salt: 0)]
            ),
            "hanging stage": (2, Concurrency(concurrency: .max, ordered: false, bufferLimit: .max)),
            "read ahead": Int?.none,
            "position": 0,
            "stubborn": false,
            "cancelAfter": Int?.none,
        ]
    ]
}

/// Work that ignores cancellation, like a long loop that never checks
/// `Task.isCancelled`: each `run()` goes on until `release()`, cancelled or
/// not. It counts the runs that started, the ones still going, and the ones
/// whose task was cancelled.
///
/// A run's cancel is counted as it is made, in its cancellation handler, as
/// `CancellationProbe` counts it, so `uncancelled` is 0 as soon as every
/// cancel has been made.
final class StubbornWork: Sendable {
    private struct State {
        var started = 0
        var ended = 0
        var cancelled = 0
        var released = false
        var waiting: [CheckedContinuation<Void, Never>] = []
    }
    private let state = Mutex(State())

    func run() async {
        state.withLock { $0.started += 1 }
        await withTaskCancellationHandler {
            await withCheckedContinuation { continuation in
                let released = state.withLock { state in
                    if !state.released { state.waiting.append(continuation) }
                    return state.released
                }
                if released { continuation.resume() }
            }
        } onCancel: {
            state.withLock { $0.cancelled += 1 }
        }
        state.withLock { $0.ended += 1 }
    }

    /// Ends every run, and makes every later one end at once.
    func release() {
        let waiting = state.withLock { state in
            state.released = true
            defer { state.waiting = [] }
            return state.waiting
        }
        for continuation in waiting {
            continuation.resume()
        }
    }

    var started: Int { state.withLock { $0.started } }

    /// The runs that started and haven't ended.
    var running: Int { state.withLock { $0.started - $0.ended } }

    /// The runs that started and whose task hasn't been cancelled.
    var uncancelled: Int { state.withLock { $0.started - $0.cancelled } }
}

/// Waits until `condition` holds, for at most `limit`, or until the task is
/// cancelled. Returns whether it holds.
@discardableResult
func until(within limit: Duration, _ condition: () -> Bool) async -> Bool {
    let clock = ContinuousClock()
    let deadline = clock.now + limit
    while !condition() {
        guard clock.now < deadline, !Task.isCancelled else { return false }
        try? await Task.sleep(for: .milliseconds(1))
    }
    return true
}

/// What a pipe ending in `FailOnCancellation` fails with.
enum Outcome: Error, Hashable {
    /// A failure of the pipe before it.
    case pipe(Fail)
    /// The stage's own failure, after a cancel.
    case cancelled
}

#endif
