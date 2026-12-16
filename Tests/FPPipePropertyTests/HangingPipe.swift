// Hegel runs on macOS and Linux only; see Package.swift.
#if os(macOS) || os(Linux)

import FPPipe
import HegelTesting
import Synchronization

// The pipe that `stoppingTheReaderCancelsItsWork` draws: a stage that hangs on
// some values, and how far a reader reads it.

/// Where a hang runs.
enum HangingStage: Sendable {
    /// In the closure of an `AsyncMap` that runs like this.
    case closure(Concurrency)
    /// In the inner sequence of a `FlatMapAsyncSequence` with this
    /// `bufferSize`. The stage's reading task reads the inner sequences.
    case readAhead(bufferSize: Int)

    /// How many hangs stop the stage from giving more. One when it keeps
    /// the source order, since a hang holds back every element after it.
    /// Unordered, one for each of its `concurrency` slots.
    var blocking: Int {
        switch self {
            case .closure(let c): c.ordered ? 1 : c.concurrency
            case .readAhead: 1
        }
    }
}

/// A pipe with a stage that hangs on some values, and how far a reader
/// reads it: what `stoppingTheReaderCancelsItsWork` draws.
struct HangingPipe: Sendable {
    let spec: PipeSpec
    /// The stage hangs on the values this divides.
    let modulus: Int
    let stage: HangingStage
    /// The hanging stage goes before this stage of `spec`.
    let position: Int
    /// The elements the reader takes, at most the ones it surely gets. Nil
    /// when no count is sure: the reader then reads until a hang starts or
    /// the pipe ends.
    let wanted: Int?
    /// The most elements the reader reads: `wanted`, or, when it is nil,
    /// the most the pipe gives in any order.
    let mostRead: Int
    /// After taking them, the reader waits a little for a hang to start.
    let lingers: Bool
    /// The hangs ignore their cancel.
    let stubborn: Bool
    /// The values upstream of the stage that hang.
    let hangs: Int

    static func draw(_ tc: TestCase) throws -> HangingPipe {
        let policy = try tc.draw(PipeGen.policy, named: "policy")
        let spec = try tc.draw(PipeGen.spec(policy), named: "pipe")
        // 1 hangs on every value, 2 on half; any modulus sometimes.
        let (m, closure) = try tc.draw(
            Hegel.zip(.oneOf(.int(in: 1...3), PipeGen.modulus), PipeGen.parallel),
            named: "hanging stage"
        )
        // With a `bufferSize` of 1 the inner sequences run in the reader's
        // task, and the reader never reads up to a hang.
        let readAhead = try tc.draw(
            Gen<Int?>.oneOf(.just(nil), PipeGen.parallelSize.map { Optional($0) }),
            named: "read ahead"
        )
        let stage = readAhead.map { HangingStage.readAhead(bufferSize: $0) } ?? .closure(closure)
        let position = try tc.draw(.int(in: 0...spec.stages.count), named: "position")
        let before = Array(spec.stages[..<position])
        let after = Array(spec.stages[position...])
        let upstream = drained(spec.input, before)
        let hangs = upstream.count { element in
            if case .success(let v) = element { F.matches(m, v) } else { false }
        }
        // Every element gets through the stages after it, which end nothing
        // early: the most any order gives.
        let mostRead = drained(upstream, opened(after)).count

        // Nothing drawn is unordered before `Take`, `Drop` or an `Until`
        // stage (`PipeGen.orderedBeforeCounts`), but the hanging stage can
        // be. Which elements those keep then depends on which finish first,
        // and so does how many the stages after them give.
        if case .closure(let c) = stage, c.isUnordered, after.contains(where: \.op.dependsOnOrder) {
            tc.note("no count is sure: a later stage keeps elements by their order")
            let stubborn = try tc.draw(.bool(), named: "stubborn")
            return HangingPipe(
                spec: spec,
                modulus: m,
                stage: stage,
                position: position,
                wanted: nil,
                mostRead: mostRead,
                lingers: false,
                stubborn: stubborn,
                hangs: hangs
            )
        }

        let passing = readyElements(
            upstream,
            blocking: stage.blocking,
            hangs: { F.matches(m, $0) },
            inOrder: !before.contains(where: \.isUnordered)
        )
        // How many elements the stages after it give, from those, does not
        // depend on their order.
        let ready = drained(passing, after).count
        let wanted = try tc.draw(.int(in: 0...ready), named: "wanted")
        // A reader that stops at once often leaves before the stage reads
        // ahead to a hanging value. One that lingers gives it time.
        let lingers = try tc.draw(.bool(), named: "lingers")
        let stubborn = try tc.draw(.bool(), named: "stubborn")
        return HangingPipe(
            spec: spec,
            modulus: m,
            stage: stage,
            position: position,
            wanted: wanted,
            mostRead: wanted,
            lingers: lingers,
            stubborn: stubborn,
            hangs: hangs
        )
    }

    /// Builds the pipe, with `hang` as the work of a value that hangs, and
    /// reads it: `wanted` elements, or until a hang starts. Lingering, it
    /// then waits a little for `started`, the hangs that started, to be more
    /// than 0. Returns how many elements it got.
    func read(
        cancellation: Cancellation,
        started: @escaping @Sendable () -> Int,
        hang: @escaping @Sendable () async -> Void
    ) async -> Int {
        let m = modulus
        let pipe = spec.pipe(
            hangingAt: position,
            stage,
            on: { F.matches(m, $0) },
            log: Log(onProgress: { cancellation.beat() }),
            hang: { v in
                cancellation.checkpoint("hang \(v)")
                await hang()
            }
        )
        guard let wanted else {
            return await readUntilAHang(pipe, cancellation: cancellation, started: started)
        }
        var iterator = pipe.makeAsyncIterator()
        var got = 0
        while got < wanted, await iterator.next() != nil {
            got += 1
            cancellation.checkpoint("reader got \(got)")
        }
        if lingers, hangs > 0 {
            await until(within: .milliseconds(50)) { started() > 0 }
        }
        return got
    }

    /// Reads `pipe` in a child task until a hang starts or the pipe ends,
    /// then cancels the read. Returns how many elements it got.
    private func readUntilAHang(
        _ pipe: Pipe<Int, Fail>,
        cancellation: Cancellation,
        started: @escaping @Sendable () -> Int
    ) async -> Int {
        let state = ReaderState()
        await withTaskGroup(of: Void.self) { group in
            group.addTask {
                for await _ in pipe {
                    cancellation.checkpoint("reader got \(state.got())")
                }
                state.end()
            }
            // A hang starts, or the pipe ends, by itself: when neither does,
            // the stall detection fails the test case.
            await until(within: stallLimit) { started() > 0 || state.ended }
            group.cancelAll()
        }
        return state.count
    }
}

/// What a reader in a child task got, and whether its pipe ended.
final class ReaderState: Sendable {
    private let state = Mutex((count: 0, ended: false))

    /// Counts one more element, and returns the count.
    func got() -> Int {
        state.withLock { state in
            state.count += 1
            return state.count
        }
    }

    func end() { state.withLock { $0.ended = true } }

    var count: Int { state.withLock { $0.count } }
    var ended: Bool { state.withLock { $0.ended } }
}

/// One value, given after `hang` when `hangs` is true.
struct HangingOne: AsyncSequence, Sendable {
    typealias Failure = Never
    let value: Int
    let hangs: Bool
    let hang: @Sendable (Int) async -> Void

    struct AsyncIterator: AsyncIteratorProtocol {
        let sequence: HangingOne
        var done = false

        mutating func next() async -> Int? {
            guard !done else { return nil }
            done = true
            if sequence.hangs { await sequence.hang(sequence.value) }
            return sequence.value
        }
    }

    func makeAsyncIterator() -> AsyncIterator {
        AsyncIterator(sequence: self)
    }
}

/// The elements a reader surely gets through a stage that hangs on the
/// values `hangs` picks, from `elements` in the model's order, though not
/// always in that order. When `inOrder` is false, timing upstream decides
/// the order, so it counts on the worst one.
///
/// Each hang holds back the stage until `blocking` hangs do. A stage that
/// keeps the source order stops at its first hang. An unordered one stops
/// once a hang holds each of its slots.
func readyElements(
    _ elements: [Element],
    blocking: Int,
    hangs: (Int) -> Bool,
    inOrder: Bool
) -> [Element] {
    let hanging = elements.map { element in
        if case .success(let v) = element { hangs(v) } else { false }
    }
    guard inOrder else {
        let hung = hanging.count(where: \.self)
        return hung < blocking ? zip(elements, hanging).filter { !$1 }.map(\.0) : []
    }
    var ready: [Element] = []
    var hung = 0
    for (element, hangs) in zip(elements, hanging) {
        if hangs {
            hung += 1
            if hung == blocking { break }
        } else {
            ready.append(element)
        }
    }
    return ready
}

extension PipeSpec {
    /// This pipe with one more stage before stage `position`: an
    /// `AsyncMap`, or a `FlatMapAsyncSequence` that gives each value once,
    /// that passes each value on, after `hang` for the values `hangs` picks.
    func pipe(
        hangingAt position: Int,
        _ stage: HangingStage,
        on hangs: @escaping @Sendable (Int) -> Bool,
        log: Log,
        hang: @escaping @Sendable (Int) async -> Void
    ) -> Pipe<Int, Fail> {
        var pipe = PipeSpec(
            input: input,
            stages: Array(stages[..<position]),
            source: source,
            sourceYields: sourceYields
        ).pipe(log: log)
        switch stage {
            case .closure(let c):
                pipe = AsyncMap(
                    concurrency: c.concurrency,
                    ordered: c.ordered,
                    bufferLimit: c.bufferLimit
                ) { (v: Int) in
                    if hangs(v) { await hang(v) }
                    return v
                }.attach(pipe)
            case .readAhead(let size):
                pipe = FlatMapAsyncSequence(bufferSize: size) { (v: Int) in
                    HangingOne(value: v, hangs: hangs(v), hang: hang)
                }.attach(pipe)
        }
        for (offset, later) in stages[position...].enumerated() {
            pipe = later.attach(pipe, index: position + 1 + offset, log: log)
        }
        return pipe
    }
}

#endif
