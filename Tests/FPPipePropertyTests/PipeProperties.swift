// Hegel runs on macOS and Linux only; see Package.swift.
#if os(macOS) || os(Linux)

import FP
import FPPipe
import HegelTesting
import Testing

/// The states the properties exist to test, as `tc.event` labels. Each
/// `property(reaching:)` fails a run that never records one of its labels.
enum Reach {
    static let unordered = "an unordered stage"
    static let reordered = "output came out of source order"
    static let overlapped = "a stage's closures overlapped"
    static let atConcurrencyLimit = "a concurrent stage ran its limit of closures"
    static let atBufferLimit = "an ordered stage's bufferLimit held its closures back"
    static let stoppedEarly = "the reader stopped before the pipe ended"
    static let unorderedStoppedEarly = "the reader stopped an unordered pipe early"
    static let failureReached = "the pipe gave a failure"
    static let countCut = "Take or Drop changed an unordered output"
    static let untilCut = "an Until stage ended an unordered output early"
    static let concurrentRerun = "a concurrent pipe gave elements twice"
    static let cancelledMidway = "the reader was cancelled with elements left"
    static let leftHanging = "a closure hung when the reader stopped"
    static let cancelledWhileHanging = "the reader was cancelled with a closure hung"
    static let stoppedWhileHanging = "the reader stopped by itself with a closure hung"
    static let hungBehindStages = "a closure hung behind later stages"
    static let endedBeforeItsWork = "the reader ended while a closure ignored its cancel"
    static let hungReadingAhead = "a read-ahead task hung when the reader stopped"
    static let hungBeforeACut = "an unordered closure hung before Take, Drop or an Until stage"
    static let heldBack = "a slow reader held the source back"
    static let droppedWhileHeldBack = "a slow reader held back a stage that drops elements"
    static let waitedPastConcurrency = "more results waited behind a slow element than concurrency"
    static let bufferGrew = "a stage's buffer grew past the room it made"
    static let grewPastPreallocation = "a stage's buffer grew past the preallocation limit"
    static let failuresWaited = "failures and successes waited together"
    static let concurrentEnded = "a concurrent pipe ended"
    static let endedBeforeTheSource = "a pipe ended before its source did"
    static let failedMidway = "FailOnCancellation failed a pipe with elements left"
    static let failedAtTheEnd = "FailOnCancellation failed a pipe after its last element"
}

@Suite("Pipe properties", .hegel)
struct PipeProperties {
    /// Any chain of stages, read by any sink, gives what the model gives.
    ///
    /// - With no unordered stage, the output is the same, in order.
    /// - With one, it is what some order of the model's output gives.
    /// - With nothing concurrent, the source reads and side effects happen
    ///   in the same order too: the pipe reads only what the sink needs.
    /// - Otherwise, when every element is read, the same side effects
    ///   happen, in some order; when not, only ones the model could cause.
    @Test
    func pipesMatchTheModel() async throws {
        try await property(
            reaching: [
                Reach.unordered, Reach.reordered, Reach.overlapped, Reach.stoppedEarly,
                Reach.unorderedStoppedEarly, Reach.failureReached,
            ]
        ) { tc in
            let policy = try tc.draw(PipeGen.policy, named: "policy")
            let spec = try tc.draw(PipeGen.spec(policy), named: "pipe")
            let stages = spec.stages
            let unordered = stages.contains(where: \.isUnordered)
            let concurrent = stages.contains(where: \.isConcurrent)
            // `toArray` half the time: it reads every element, so it checks
            // the most, the multiset of an unordered pipe included.
            let sink = try tc.draw(
                .oneOf(.just(.toArray), .element(of: Sink.allCases)),
                named: "sink"
            )
            let consumer =
                sink == .toArray
                ? try tc.draw(.element(of: Consumer.allCases), named: "consumer") : .prompt
            let prefixLength =
                sink == .prefix
                ? try tc.draw(.oneOf(.int(in: 0...4), .int(in: 0...Int.max)), named: "prefix")
                : 0

            let (real, log) = try await tc.withStallDetection(after: stallLimit) { heartbeat in
                let log = Log(onProgress: { heartbeat.beat() })
                let pipe = spec.pipe(log: log)
                return (await sink.run(pipe, consumer, prefixLength: prefixLength), log)
            }
            let modelLog = ModelLog()
            let expected = sink.run(
                modelPipe(spec.input, stages, log: modelLog),
                prefixLength: prefixLength
            )
            let all = drained(spec.input, stages)

            if unordered {
                expectSomeOrder(real, of: all, sink: sink, prefixLength: prefixLength)
            } else {
                #expect(real == expected)
            }
            if !concurrent {
                #expect(log.all == modelLog.entries)
            } else if sink == .toArray, !stages.contains(where: \.op.endsEarly) {
                #expect(counts(log.all) == counts(modelLog.entries))
            } else {
                expectPlausibleLog(log.all, spec)
            }

            let stoppedEarly =
                sink != .toArray && modelReads(modelLog) < modelReads(drainedLog(spec))
            try recordReach(tc, spec, real: real, log: log, stoppedEarly: stoppedEarly)
        }
    }

    /// An iterator that has ended stays ended: each later `next()` gives
    /// `nil`.
    @Test
    func endedIteratorsStayEnded() async throws {
        try await property(reaching: [Reach.concurrentEnded, Reach.endedBeforeTheSource]) { tc in
            let policy = try tc.draw(PipeGen.policy, named: "policy")
            let spec = try tc.draw(PipeGen.spec(policy), named: "pipe")
            let late = try await tc.withStallDetection(after: stallLimit) { heartbeat in
                let pipe = spec.pipe(log: Log(onProgress: { heartbeat.beat() }))
                var iterator = pipe.makeAsyncIterator()
                while await iterator.next() != nil {}
                var late: [Element] = []
                for _ in 0..<2 {
                    if let element = await iterator.next() { late.append(element) }
                }
                return late
            }
            #expect(late.isEmpty, "the iterator gave \(late) after it ended")

            if spec.stages.contains(where: \.isConcurrent) { try tc.event(Reach.concurrentEnded) }
            if modelReads(drainedLog(spec)) < spec.input.count {
                try tc.event(Reach.endedBeforeTheSource)
            }
        }
    }

    /// `Take` or `Drop` after an unordered stage keeps elements that depend
    /// on timing, but how many it keeps does not, and each is one the pipe
    /// without it would give. An `Until` stage there keeps some order of
    /// them, cut after its first failure or success.
    @Test
    func countingAfterUnorderedStages() async throws {
        try await property(reaching: [Reach.countCut, Reach.untilCut]) { tc in
            let policy = try tc.draw(PipeGen.policy, named: "policy")
            var spec = try tc.draw(PipeGen.spec(policy), named: "pipe")
            let unordered = try tc.draw(
                Hegel.zip(
                    PipeGen.op.filter(\.hasConcurrency),
                    PipeGen.parallel,
                    .int()
                ),
                named: "unordered stage"
            )
            let tail = try tc.draw(
                .oneOf(
                    Hegel.zip(.bool(), PipeGen.count).map { $0 ? Op.take($1) : Op.drop($1) },
                    .element(of: [Op.untilFailure, .untilSuccess])
                ),
                named: "tail"
            )
            var concurrency = unordered.1
            concurrency.ordered = false
            spec.stages += [
                Stage(op: unordered.0, async: concurrency, salt: unordered.2),
                Stage(op: tail, async: nil, salt: 0),
            ]

            let counted = spec
            let (real, log) = try await tc.withStallDetection(after: stallLimit) { heartbeat in
                let log = Log(onProgress: { heartbeat.beat() })
                return (await counted.pipe(log: log).toArray(), log.all)
            }
            let all = drained(spec.input, Array(spec.stages.dropLast()))
            #expect(isSubmultiset(real, of: all), "\(real) has elements the pipe would not give")
            expectPlausibleLog(log, spec)

            switch tail {
                case .untilFailure, .untilSuccess:
                    expectUntil(real, of: all, stopsOnSuccess: tail == .untilSuccess)
                    if real.count < all.count { try tc.event(Reach.untilCut) }
                default:
                    let count =
                        if case .take(let n) = tail {
                            min(n, all.count)
                        } else if case .drop(let n) = tail {
                            all.count - min(n, all.count)
                        } else {
                            preconditionFailure("\(tail) is not a tail")
                        }
                    #expect(real.count == count)
                    if count > 0, count < all.count { try tc.event(Reach.countCut) }
            }
        }
    }

    /// A pipe stores no state: reading it again reads its source again, and
    /// gives the same elements.
    ///
    /// With nothing concurrent, or nothing that ends the pipe early, both
    /// runs read the source the same number of times. Otherwise the reads
    /// depend on timing: a concurrent stage reads ahead until a later stage
    /// ends the pipe, and before `Take(0)` it may read nothing or something.
    /// But no stage makes an element without one to read, so a second run
    /// that gives an element read the source.
    @Test
    func pipesRunAgain() async throws {
        try await property(reaching: [Reach.concurrentRerun]) { tc in
            let policy = try tc.draw(PipeGen.policy, named: "policy")
            let spec = try tc.draw(PipeGen.spec(policy), named: "pipe")
            let (first, second, reads) = try await tc.withStallDetection(after: stallLimit) {
                heartbeat in
                let log = Log(onProgress: { heartbeat.beat() })
                let pipe = spec.pipe(log: log)
                let first = await pipe.toArray()
                let firstReads = log.reads
                let second = await pipe.toArray()
                return (first, second, (first: firstReads, second: log.reads - firstReads))
            }
            if spec.stages.contains(where: \.isUnordered) {
                #expect(counts(first) == counts(second))
            } else {
                #expect(first == second)
            }
            let concurrent = spec.stages.contains(where: \.isConcurrent)
            if !concurrent || !spec.stages.contains(where: \.op.endsEarly) {
                #expect(
                    reads.second == reads.first,
                    "the first run read \(reads.first) elements, the second \(reads.second)"
                )
            } else if !second.isEmpty {
                #expect(reads.second > 0, "the second run gave elements without reading the source")
            }

            if !first.isEmpty, concurrent {
                try tc.event(Reach.concurrentRerun)
            }
        }
    }

    /// The builder, with any of its optional stages switched on, an
    /// `if`/`else` and a `switch`, gives the same pipe as the model: as a
    /// pipe, as an `OpenPipe`, and from a source that cannot fail, widened by
    /// its first stage.
    ///
    /// With nothing concurrent, the source reads and side effects happen as
    /// in the model. The concurrent slots are ordered, so with `Take` off,
    /// `toArray()` reads to the end and the same ones happen, in some order.
    @Test
    func builderMatchesTheModel() async throws {
        try await property(reaching: ["if", "else", "switch 0", "switch 1", "switch 2"]) { tc in
            let failureRate = try tc.draw(PipeGen.failureRate, named: "failureRate")
            let input = try tc.draw(PipeGen.input(failureRate: failureRate), named: "input")
            let p = try tc.draw(
                Hegel.zip(
                    .array(of: .bool(), count: BuilderSlots.count...BuilderSlots.count),
                    .int(in: 0...2),
                    PipeGen.small,
                    PipeGen.modulus,
                    PipeGen.value,
                    PipeGen.count,
                    PipeGen.bufferSize,
                    Hegel.zip(
                        .oneOf(.int(in: 1...4), .int(in: 1...Int.max), .just(.max)),
                        .oneOf(.just(Int.max), .int(in: 0...4), .int(in: 0...Int.max))
                    )
                ).map {
                    BuilderParameters(
                        on: $0,
                        branch: $1,
                        a: $2,
                        m: $3,
                        x: $4,
                        n: $5,
                        size: $6,
                        c: $7.0,
                        b: $7.1
                    )
                },
                named: "parameters"
            )
            let mode = try tc.draw(.element(of: BuilderMode.allCases), named: "mode")

            let values = input.compactMap { try? $0.get() }
            let modelInput = mode == .widened ? values.map(Element.success) : input
            let slots = BuilderSlots.stages(p)
            tc.note("stages: \(slots.map(\.stage))")
            let (real, log) = try await tc.withStallDetection(after: stallLimit) { heartbeat in
                let log = Log(onProgress: { heartbeat.beat() })
                let pipe: Pipe<Int, Fail> =
                    switch mode {
                        case .pipe: builtPipe(LoggedSource(elements: input, log: log), p, log: log)
                        case .openPipe:
                            builtOpenPipe(LoggedSource(elements: input, log: log), p, log: log)
                        case .widened: builtWidenedPipe(values, p, log: log)
                    }
                return (await pipe.toArray(), log.all)
            }

            let modelLog = ModelLog()
            var pull: Pull = modelPipe(modelInput, [], log: modelLog)
            for (index, stage) in slots {
                pull = stage.op.model(pull, index: index, log: modelLog)
            }
            #expect(real == Sink.toArray.run(pull).elements)
            // `From` logs no reads.
            let expected =
                mode == .widened
                ? modelLog.entries.filter { !$0.hasPrefix("read ") } : modelLog.entries
            let takes = p.on[BuilderSlots.take]
            if !slots.contains(where: \.stage.isConcurrent) {
                #expect(log == expected)
            } else if !takes {
                #expect(counts(log) == counts(expected), "\(log) is not \(expected) in any order")
            }

            try tc.event(p.on[BuilderSlots.count - 1] ? "if" : "else")
            try tc.event("switch \(p.branch)")
        }
    }
}

// MARK: - Reach

/// Records the states `pipesMatchTheModel` reached.
func recordReach(
    _ tc: TestCase,
    _ spec: PipeSpec,
    real: SinkOutput,
    log: Log,
    stoppedEarly: Bool
) throws {
    let all = drained(spec.input, spec.stages)
    let unordered = spec.stages.contains(where: \.isUnordered)
    if unordered {
        try tc.event(Reach.unordered)
        if case .array(let got) = real, got != Array(all.prefix(got.count)) {
            try tc.event(Reach.reordered)
        }
    }
    if spec.stages.indices.contains(where: { log.peak($0) > 1 }) { try tc.event(Reach.overlapped) }
    if stoppedEarly {
        try tc.event(Reach.stoppedEarly)
        if unordered { try tc.event(Reach.unorderedStoppedEarly) }
    }
    if all.contains(where: { (try? $0.get()) == nil }) { try tc.event(Reach.failureReached) }
    try tc.event("input count", value: Double(spec.input.count))
    try tc.event("stage count", value: Double(spec.stages.count))
}

// MARK: - Unordered sinks

/// Checks what a sink gave from an unordered pipe: what it gives from some
/// order of `all`, the model's output read to the end.
func expectSomeOrder(_ real: SinkOutput, of all: [Element], sink: Sink, prefixLength: Int) {
    let values = all.compactMap { try? $0.get() }
    let failures = all.compactMap { element -> Fail? in
        if case .failure(let f) = element { f } else { nil }
    }
    switch real {
        case .array(let got): expectSomeOrder(got, of: all, sink: sink, prefixLength: prefixLength)
        case .separated(let gotValues, let gotFailures):
            #expect(counts(gotValues) == counts(values), "separate gave \(gotValues)")
            #expect(counts(gotFailures) == counts(failures), "separate gave \(gotFailures)")
        case .first(let got), .last(let got): expectOneOf(got, all)
        case .firstSuccess(let got), .lastSuccess(let got): expectOneOf(got, values)
        case .firstError(let got), .lastError(let got): expectOneOf(got, failures)
        case .firstSuccessOrLastError(let got):
            // A success when there is one; otherwise a failure, or nil.
            let candidates =
                values.isEmpty ? failures.map(Element.failure) : values.map(Element.success)
            expectOneOf(got, candidates)
        case .result(.success(let got)):
            #expect(failures.isEmpty, "toResult succeeded, but the pipe gives \(failures)")
            #expect(counts(got) == counts(values), "toResult gave \(got), not \(values)")
        case .result(.failure(let got)):
            #expect(failures.contains(got), "toResult failed with \(got), not in \(failures)")
        case .reduce(.success(let got)):
            #expect(failures.isEmpty, "reduce succeeded, but the pipe gives \(failures)")
            // `reduce` folds in an order the timing picks. `reduce(into:)`
            // sums, so its value is known.
            if sink == .reduceInto {
                #expect(got == values.reduce(0, &+), "reduce(into:) gave \(got), not the sum")
            }
        case .reduce(.failure(let got)):
            #expect(failures.contains(got), "reduce failed with \(got), not in \(failures)")
    }
}

/// Checks the elements a sink gave from an unordered pipe, in the order it
/// gave them.
func expectSomeOrder(_ got: [Element], of all: [Element], sink: Sink, prefixLength: Int) {
    switch sink {
        case .toArray: #expect(counts(got) == counts(all), "\(got) is not \(all) in any order")
        case .untilFailure, .untilSuccess:
            expectUntil(got, of: all, stopsOnSuccess: sink == .untilSuccess)
        default:
            #expect(got.count == min(prefixLength, all.count), "the prefix has the wrong length")
            #expect(isSubmultiset(got, of: all), "\(got) has elements the pipe would not give")
    }
}

/// Checks what `untilFailure()`, `untilSuccess()` or an `Until` stage gave
/// from an unordered pipe: some order of `all`, cut after its first failure,
/// or success, if it has one.
func expectUntil(
    _ got: [Element],
    of all: [Element],
    stopsOnSuccess: Bool,
    sourceLocation: SourceLocation = #_sourceLocation
) {
    let stops = { (element: Element) in (element.success != nil) == stopsOnSuccess }
    #expect(
        isSubmultiset(got, of: all),
        "\(got) has elements the pipe would not give",
        sourceLocation: sourceLocation
    )
    #expect(
        !got.dropLast().contains(where: stops),
        "\(got) goes on past an element it stops at",
        sourceLocation: sourceLocation
    )
    if got.last.map(stops) != true {
        #expect(
            counts(got) == counts(all),
            "\(got) ended before the pipe did, with nothing to stop at",
            sourceLocation: sourceLocation
        )
    }
}

/// Checks what a `first` sink gave: one of `candidates`, or nil when there
/// are none.
func expectOneOf<T: Equatable>(
    _ got: T?,
    _ candidates: [T],
    sourceLocation: SourceLocation = #_sourceLocation
) {
    guard let got else {
        #expect(
            candidates.isEmpty,
            "gave nil, not one of \(candidates)",
            sourceLocation: sourceLocation
        )
        return
    }
    #expect(
        candidates.contains(got),
        "gave \(got), not one of \(candidates)",
        sourceLocation: sourceLocation
    )
}

// MARK: - Reach helpers

/// How many source reads a model log holds.
func modelReads(_ log: ModelLog) -> Int {
    log.entries.count(where: { $0.hasPrefix("read ") })
}

/// The log of the model read to the end.
func drainedLog(_ spec: PipeSpec) -> ModelLog {
    let log = ModelLog()
    _ = drained(spec.input, spec.stages, log: log)
    return log
}

#endif
