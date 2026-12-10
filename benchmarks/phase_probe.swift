// Real Metal allocation/release at an engine-owned synchronized boundary.
import AiRuntime
import Darwin
import Foundation
import Metal

func check(_ value: Bool, _ reason: String) {
    if !value {
        FileHandle.standardError.write(Data((reason + "\n").utf8))
        exit(1)
    }
}
guard CommandLine.arguments.count == 3,
      let device = MTLCreateSystemDefaultDevice(),
      let gate = air_stage_open() else { exit(2) }
let root = URL(fileURLWithPath: CommandLine.arguments[1], isDirectory: true)
let role = CommandLine.arguments[2]
let mib = 1024 * 1024
func mark(_ name: String) {
    check(FileManager.default.createFile(atPath: root.appendingPathComponent(name).path, contents: Data()), name)
}
func wait(_ name: String) {
    let deadline = ProcessInfo.processInfo.systemUptime + 30
    while !FileManager.default.fileExists(atPath: root.appendingPathComponent(name).path) {
        check(ProcessInfo.processInfo.systemUptime < deadline, "timeout: " + name)
        usleep(10000)
    }
}
func withBuffer(_ count: Int, _ after: (UInt64) -> Void) {
    autoreleasepool {
        guard let queue = device.makeCommandQueue(),
              let buffer = device.makeBuffer(length: count*mib, options: .storageModeShared),
              let command = queue.makeCommandBuffer(),
              let encoder = command.makeBlitCommandEncoder() else { exit(3) }
        // Reserve before allocation; the actual GPU fill touches the entire buffer.
        check(air_stage_acquire(gate,false)==0,"stage acquire")
        encoder.fill(buffer: buffer, range: 0..<buffer.length, value: 0x5a)
        encoder.endEncoding()
        command.commit()
        command.waitUntilCompleted()
        check(command.status == .completed,"Metal fill")
        check(air_stage_release(gate)==0,"stage release")
        let values=buffer.contents().bindMemory(to: UInt8.self, capacity: buffer.length)
        for i in stride(from: 0, to: buffer.length, by: 4096) {
            check(values[i]==0x5a,"buffer mismatch")
        }
        after(UInt64(device.currentAllocatedSize))
        // The buffer has no future reader. Explicitly discard its contents
        // before releasing the last reference and draining the autorelease pool.
        _ = buffer.setPurgeableState(.empty)
    }
}
func reserve(_ amount: UInt64) -> Int32 {
    air_stage_reserve_mib(gate, amount, UInt64(device.currentAllocatedSize))
}
var result: [String: Any] = ["role":role]
if role == "owner" {
    withBuffer(384) { allocated in
        result["before_release_bytes"]=allocated
        // Cannot lower below actual live allocation.
        check(reserve(256)==1,"live buffer shrink must be denied")
        mark("owner-ready")
        wait("release-owner")
    }
    result["after_release_bytes"]=device.currentAllocatedSize
    // Metal/driver accounting may lag the release of the last reference.
    // Retry only while holding the existing full reservation, never a gate.
    let deadline = ProcessInfo.processInfo.systemUptime + 2
    var decision = reserve(256)
    while decision == 1 && ProcessInfo.processInfo.systemUptime < deadline {
        usleep(50000)
        decision = reserve(256)
    }
    result["after_release_bytes"]=device.currentAllocatedSize
    check(decision==0,"shrink failed; current Metal bytes: \(device.currentAllocatedSize)")
    mark("owner-small")
    wait("expand-owner")
    check(reserve(768)==1,"growth must be denied during overlap")
    mark("owner-denied")
    wait("restore-owner")
    check(reserve(768)==0,"growth after peer exit must be granted")
    withBuffer(384) { allocated in
        result["restored_bytes"]=allocated
    }
    mark("owner-restored")
} else if role == "peer" {
    withBuffer(128) { allocated in
        result["peer_bytes"]=allocated
        mark("peer-ready")
        wait("release-peer")
    }
} else { exit(2) }
air_stage_close(gate)
result["output_verified"]=true
print(String(decoding: try! JSONSerialization.data(withJSONObject: result,options:[.sortedKeys]),as:UTF8.self))
