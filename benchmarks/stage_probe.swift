// Real Metal command buffers with optional Rust stage leases. Synthetic, not inference.
import Foundation
import Metal
import Darwin
import AiRuntime

func fail(_ message: String) -> Never {
    FileHandle.standardError.write(Data((message + "\n").utf8))
    exit(1)
}
func now() -> UInt64 { DispatchTime.now().uptimeNanoseconds }
func ms(_ ns: UInt64) -> Double { Double(ns) / 1e6 }
func emit(_ result: [String: Any]) {
    do {
        let data = try JSONSerialization.data(withJSONObject: result, options: [.sortedKeys])
        print(String(decoding: data, as: UTF8.self))
    } catch { fail(String(describing: error)) }
}
let args = CommandLine.arguments
if args.count == 2 && args[1] == "--gate-bench" {
    guard let gate = air_stage_open() else { fail("open stage gate") }
    let n = 10000
    var times: [UInt64] = []
    times.reserveCapacity(n)
    for _ in 0..<n {
        let t = now()
        guard air_stage_acquire(gate, false) == 0, air_stage_release(gate) == 0 else {
            fail("gate round trip")
        }
        times.append(now() - t)
    }
    air_stage_close(gate)
    times.sort()
    emit(["samples": n, "median_us": Double(times[n/2])/1000,
          "p95_us": Double(times[n*95/100])/1000])
    exit(0)
}
guard args.count == 7, let mib = Int(args[1]), let passes = Int(args[2]),
      let rounds = UInt32(args[3]), let chunk = Int(args[4]), let cpuRounds = Int(args[5]),
      (1...128).contains(mib), (1...128).contains(passes), (1...64).contains(rounds),
      (1...passes).contains(chunk), (0...10_000_000).contains(cpuRounds),
      ["direct","cooperative"].contains(args[6]) else {
    fail("usage: stage-probe MIB PASSES ROUNDS CHUNK CPU_ROUNDS direct|cooperative")
}
let gated = args[6] == "cooperative"
let gate = gated ? air_stage_open() : nil
if gated && gate == nil { fail("open stage gate") }
guard let device = MTLCreateSystemDefaultDevice(), let queue = device.makeCommandQueue() else {
    fail("Metal unavailable")
}
let source = """
#include <metal_stdlib>
using namespace metal;
kernel void step(device const float *a [[buffer(0)]], device float *b [[buffer(1)]],
                 constant uint &rounds [[buffer(2)]], uint i [[thread_position_in_grid]]) {
    float x = a[i];
    for (uint j=0; j<rounds; ++j) { x = fma(x, 0.99991f, 0.00013f); }
    b[i] = x;
}
"""
let targetNS = ProcessInfo.processInfo.environment["AIR_PROBE_TARGET_US"].flatMap(UInt64.init).map { min($0, 1_000_000) * 1000 } ?? 0
var holdTimes: [UInt64] = []
var chosenChunks: [Int] = []
var waitNS: UInt64 = 0
var gpuMS = 0.0
var cpuNS: UInt64 = 0
var checksum: UInt64 = 1
// Dependent integer work simulates independent CPU preparation between GPU stages.
// The number of iterations is independent of command-buffer granularity.
func cpuWork(_ n: Int) {
    let t = now()
    for _ in 0..<n { checksum = (checksum ^ (checksum >> 13)) &* 0x9e3779b97f4a7c15 &+ 1 }
    cpuNS += now() - t
}
do {
    let library = try device.makeLibrary(source: source, options: nil)
    guard let fn = library.makeFunction(name: "step") else { fail("function missing") }
    let pipeline = try device.makeComputePipelineState(function: fn)
    let bytes = mib * 1024 * 1024
    let count = bytes / MemoryLayout<Float>.stride
    guard let a = device.makeBuffer(length: bytes, options: .storageModeShared),
          let b = device.makeBuffer(length: bytes, options: .storageModeShared) else { fail("allocation failed") }
    let buffers = [a,b]
    let input = a.contents().bindMemory(to: Float.self, capacity: count)
    for i in 0..<count { input[i] = Float(i % 1024) / 1024 }
    let width = min(256, pipeline.maxTotalThreadsPerThreadgroup)
    func dispatch(from: Int, count n: Int) -> UInt64 {
        guard let command = queue.makeCommandBuffer() else { fail("command buffer missing") }
        for i in from..<(from+n) {
            guard let encoder = command.makeComputeCommandEncoder() else { fail("encoder missing") }
            encoder.setComputePipelineState(pipeline)
            encoder.setBuffer(buffers[i%2], offset: 0, index: 0)
            encoder.setBuffer(buffers[(i+1)%2], offset: 0, index: 1)
            var r = rounds
            encoder.setBytes(&r, length: MemoryLayout<UInt32>.size, index: 2)
            encoder.dispatchThreads(MTLSize(width: count, height: 1, depth: 1),
                                    threadsPerThreadgroup: MTLSize(width: width, height: 1, depth: 1))
            encoder.endEncoding()
        }
        let t = now()
        if let gate = gate, air_stage_acquire(gate, false) != 0 { fail("acquire stage") }
        waitNS += now() - t
        let acquired = now()
        command.commit()
        // Optional readiness marker for staggered-arrival latency benchmarks.
        // Publish only after the first actual GPU submission.
        if from == 0, let path = ProcessInfo.processInfo.environment["AIR_PROBE_READY_FILE"] {
            do { try Data().write(to: URL(fileURLWithPath: path), options: .atomic) }
            catch { fail("could not publish readiness marker: \(error)") }
        }
        command.waitUntilCompleted()
        let hold = now() - acquired
        // Release only after the command buffer has actually completed.
        if let gate = gate, air_stage_release(gate) != 0 { fail("release stage") }
        guard command.status == .completed else { fail("GPU command failed") }
        gpuMS += (command.gpuEndTime - command.gpuStartTime) * 1000
        holdTimes.append(hold)
        chosenChunks.append(n)
        return hold
    }
    // Fixed preparation and post-processing; CPU work is identical for each chunk.
    let start = now()
    cpuWork(cpuRounds)
    var i = 0
    var nextChunk = chunk
    while i < passes {
        let n = min(nextChunk, passes-i)
        cpuWork(cpuRounds * (i+n) / passes - cpuRounds * i / passes)
        let hold = dispatch(from: i, count: n)
        i += n
        if targetNS > 0 {
            nextChunk = Int(air_stage_next_chunk(UInt32(n), hold, targetNS, UInt32(min(32, passes))))
        }
    }
    cpuWork(cpuRounds)
    let wall = ms(now()-start)
    let output = buffers[passes%2].contents().bindMemory(to: Float.self, capacity: count)
    var maxError: Float = 0
    for sample in 0..<1024 {
        let idx = sample * (count/1024) + sample % 1024
        var expected = Float(idx % 1024) / 1024
        for _ in 0..<(passes*Int(rounds)) { expected = fmaf(expected, 0.99991, 0.00013) }
        guard output[idx].isFinite else { fail("nonfinite GPU output") }
        maxError = max(maxError, abs(expected-output[idx]))
    }
    guard maxError < 0.0001, gpuMS.isFinite, gpuMS > 0 else { fail("validation failed") }
    if let gate = gate { air_stage_close(gate) }
    var usage = rusage()
    guard getrusage(RUSAGE_SELF, &usage) == 0 else { fail("getrusage failed") }
    emit(["peak_rss_bytes":usage.ru_maxrss,"metal_allocated_bytes":device.currentAllocatedSize,"wall_ms":wall,"gpu_ms":gpuMS,"gate_wait_ms":ms(waitNS),"cpu_ms":ms(cpuNS),
          "max_abs_error":maxError,"cpu_checksum":String(checksum),"chunk":chunk,"passes":passes,
          "target_us":targetNS / 1000,"chunks":chosenChunks,"hold_ms":holdTimes.map(ms)])
} catch { fail(String(describing: error)) }
