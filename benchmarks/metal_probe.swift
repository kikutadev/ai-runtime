// Deterministic, bounded synthetic Metal workload. Not model inference.
import Foundation
import Metal
import Darwin

func fail(_ message: String) -> Never {
    FileHandle.standardError.write(Data((message + "\n").utf8))
    exit(1)
}
let args = CommandLine.arguments
guard args.count == 4, let mib = Int(args[1]), let passes = Int(args[2]),
      let rounds = UInt32(args[3]), (1...128).contains(mib), (1...128).contains(passes),
      (1...256).contains(rounds) else {
    fail("usage: metal-probe BUFFER_MIB PASSES COMPUTE_ROUNDS")
}
guard let device = MTLCreateSystemDefaultDevice(),
      let queue = device.makeCommandQueue() else { fail("Metal unavailable") }
let source = """
#include <metal_stdlib>
using namespace metal;
kernel void probe(device const float *a [[buffer(0)]],
                  device float *b [[buffer(1)]],
                  constant uint &rounds [[buffer(2)]],
                  uint i [[thread_position_in_grid]]) {
    float x = a[i];
    for (uint j = 0; j < rounds; ++j) {
        x = fma(x, 0.99991f, 0.00013f);
    }
    b[i] = x;
}
"""
do {
    let library = try device.makeLibrary(source: source, options: nil)
    guard let function = library.makeFunction(name: "probe") else { fail("missing kernel") }
    let pipeline = try device.makeComputePipelineState(function: function)
    let bytes = mib * 1024 * 1024
    let count = bytes / MemoryLayout<Float>.stride
    guard let input = device.makeBuffer(length: bytes, options: .storageModeShared),
          let output = device.makeBuffer(length: bytes, options: .storageModeShared) else {
        fail("allocation failed")
    }
    let x = input.contents().bindMemory(to: Float.self, capacity: count)
    for i in 0..<count { x[i] = Float(i % 1024) / 1024 }
    let width = min(256, pipeline.maxTotalThreadsPerThreadgroup)
    func dispatch(_ n: Int) -> MTLCommandBuffer {
        guard let command = queue.makeCommandBuffer() else { fail("command buffer failed") }
        for _ in 0..<n {
            guard let encoder = command.makeComputeCommandEncoder() else { fail("encoder failed") }
            encoder.setComputePipelineState(pipeline)
            encoder.setBuffer(input, offset: 0, index: 0)
            encoder.setBuffer(output, offset: 0, index: 1)
            var r = rounds
            encoder.setBytes(&r, length: MemoryLayout<UInt32>.size, index: 2)
            encoder.dispatchThreads(MTLSize(width: count, height: 1, depth: 1),
                                    threadsPerThreadgroup: MTLSize(width: width, height: 1, depth: 1))
            encoder.endEncoding()
        }
        command.commit()
        command.waitUntilCompleted()
        guard command.status == .completed else { fail("GPU command failed: \(String(describing: command.error))") }
        return command
    }
    _ = dispatch(1) // warm up before measuring command execution
    let start = DispatchTime.now().uptimeNanoseconds
    let command = dispatch(passes)
    let wall = Double(DispatchTime.now().uptimeNanoseconds - start) / 1e6
    let gpu = (command.gpuEndTime - command.gpuStartTime) * 1000
    let y = output.contents().bindMemory(to: Float.self, capacity: count)
    var maxError: Float = 0
    // Validate samples distributed across the buffer against the same float FMA.
    for i in stride(from: 0, to: count, by: max(1, count / 4096)) {
        var expected = x[i]
        for _ in 0..<rounds { expected = fmaf(expected, 0.99991, 0.00013) }
        if !y[i].isFinite { fail("nonfinite GPU output") }
        maxError = max(maxError, abs(expected - y[i]))
    }
    guard maxError < 0.0001, gpu.isFinite, gpu > 0 else { fail("validation or timing failed") }
    let result: [String: Any] = ["buffer_mib": mib, "passes": passes, "compute_rounds": rounds,
                                "wall_ms": wall, "gpu_ms": gpu, "max_abs_error": maxError]
    let encoded = try JSONSerialization.data(withJSONObject: result, options: [.sortedKeys])
    print(String(decoding: encoded, as: UTF8.self))
} catch { fail(String(describing: error)) }
