// Hegel runs on macOS and Linux only; see Package.swift.
#if os(macOS) || os(Linux)

import HegelTesting
import Testing

extension PipeProperties {
    /// No stage runs more closures at once than its `concurrency`, or, when
    /// ordered, than `bufferLimit + 1`. The tap stages run one at a time.
    @Test
    func stagesStayWithinClosureLimits() async throws {
        try await property(
            reaching: [Reach.overlapped, Reach.atConcurrencyLimit, Reach.atBufferLimit]
        ) { tc in
            let policy = try tc.draw(PipeGen.policy, named: "policy")
            let spec = try tc.draw(PipeGen.spec(policy), named: "pipe")
            let consumer = try tc.draw(.element(of: Consumer.allCases), named: "consumer")
            let log = try await tc.withStallDetection(after: stallLimit) { heartbeat in
                let log = Log(onProgress: { heartbeat.beat() })
                _ = await Sink.toArray.run(spec.pipe(log: log), consumer)
                return log
            }
            expectWithinClosureLimits(spec.stages, log)
            try recordLimitReach(tc, spec, log)
        }
    }
}

// MARK: - Closure limits

/// Checks that no async stage ran more closures at once than the docs let
/// it: `concurrency`, and with `ordered`, `bufferLimit + 1` when that is
/// lower.
func expectWithinClosureLimits(_ stages: [Stage], _ log: Log) {
    for (index, stage) in stages.enumerated() {
        guard let async = stage.async else { continue }
        let peak = log.peak(index)
        #expect(peak <= async.concurrency, "stage \(index), \(stage), ran \(peak) closures at once")
        if async.ordered, async.isConcurrent, async.bufferLimit < async.concurrency - 1 {
            #expect(
                peak <= async.bufferLimit + 1,
                "stage \(index), \(stage), ran \(peak) closures at once"
            )
        }
    }
}

/// Records the states `stagesStayWithinClosureLimits` reached.
func recordLimitReach(_ tc: TestCase, _ spec: PipeSpec, _ log: Log) throws {
    let peaks = spec.stages.indices.map(log.peak)
    if peaks.contains(where: { $0 > 1 }) { try tc.event(Reach.overlapped) }
    for (index, stage) in spec.stages.enumerated() {
        guard let async = stage.async, async.isConcurrent, peaks[index] > 0 else { continue }
        if peaks[index] == async.concurrency { try tc.event(Reach.atConcurrencyLimit) }
        // At the limit, with more closures to run than it lets run at once.
        if async.closureLimit < async.concurrency, peaks[index] == async.closureLimit,
            log.runs(index) > async.closureLimit
        {
            try tc.event(Reach.atBufferLimit)
        }
    }
}

#endif
