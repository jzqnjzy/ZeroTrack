import Foundation
import Darwin

final class MacSoakRunner {
    let runId: String
    let userId: String
    let mode: String
    let baseRate: Int
    let primary: String
    let fallback: String
    let metricsPath: String

    private let counterLock = NSLock()
    private var trackedOk: Int64 = 0
    private var maxSeq: Int64 = 0
    private var rawBytes: Int64 = 0
    private var over16Ms: Int64 = 0
    private var latSamplesNs = [UInt64](repeating: 0, count: 4096)
    private var latCount = 0

    // v1.4 Wait-Free Realtime RTC channel telemetry
    private let rtLock = NSLock()
    private var rtOver1Ms: Int64 = 0
    private var rtLatSamplesNs = [UInt64](repeating: 0, count: 4096)
    private var rtLatCount = 0
    private var rtHandle: ZeroTrackRealtimeHandle?
    private var rtTableId: UInt32 = 0

    private let smallPool: [Data]
    private let medPool: [Data]
    private let bigPool: [Data]
    private let rtOversizePayload: Data

    init(runId: String, userId: String, mode: String, baseRate: Int, primary: String, fallback: String, metricsPath: String) {
        self.runId = runId
        self.userId = userId
        self.mode = mode
        self.baseRate = max(10, min(5000, baseRate))
        self.primary = primary
        self.fallback = fallback
        self.metricsPath = metricsPath

        self.smallPool = (0..<64).map { Self.makePayload(idx: $0, targetBytes: 256) }
        self.medPool = (0..<16).map { Self.makePayload(idx: 1000 + $0, targetBytes: 4096) }
        self.bigPool = (0..<4).map { Self.makePayload(idx: 9000 + $0, targetBytes: 20480) }
        self.rtOversizePayload = Data(repeating: 0x5A, count: 4097)
    }

    private static func makePayload(idx: Int, targetBytes: Int) -> Data {
        var s = "{\"platform\":\"macos\",\"host\":\"MacStudio\",\"k\":\(idx),\"seq_tag\":\"m\(idx * 31)\",\"blob\":\""
        let words = ["click_btn_", "home_feed_", "video_play_", "net_ok_200_", "user_session_", "cache_hit_"]
        var seed = UInt64(bitPattern: Int64(idx)) &* 6364136223846793005 &+ 1442695040888963407
        while s.utf8.count < targetBytes - 2 {
            seed = seed &* 6364136223846793005 &+ 1442695040888963407
            s.append(words[Int((seed >> 33) % UInt64(words.count))])
        }
        s.append("\"}")
        return Data(s.utf8)
    }

    func run() {
        let devKey = Data(repeating: 0x42, count: 32)
        let cfg = ZeroTrackConfig(
            endpoint: primary,
            fallbackEndpoints: fallback.isEmpty ? [] : [fallback],
            appId: "zerotrack-ha",
            keyId: 1,
            deviceKey: devKey,
            processTag: "macos_soak",
            maxDiskBytes: 20 * 1024 * 1024,
            realtime: ZeroTrackRealtimeConfig(
                enabled: true,
                ringSlots: 1024,
                maxPayloadBytes: 4096,
                laneCount: 1,
                prefaultPages: true
            ),
            respectLowPowerModeOnDesktop: false
        )
        do {
            try ZeroTrack.shared.start(config: cfg)
            ZeroTrack.shared.setUserId(userId)
            ZeroTrack.shared.setDebugReplayEveryN(25)
            self.rtTableId = try ZeroTrack.shared.registerRealtimeTable("mac_rtc_qos")
            self.rtHandle = ZeroTrack.shared.acquireRealtimeHandle()
        } catch {
            fputs("ZeroTrack macOS start error: \(error)\n", stderr)
            exit(1)
        }

        appendJsonl([
            "event": "macos_boot_start",
            "ts_ms": Int64(Date().timeIntervalSince1970 * 1000),
            "pid": Int(getpid()),
            "run_id": runId,
            "user_id": userId,
            "mode": mode,
            "active_ep": ZeroTrack.shared.activeEndpoint()
        ])

        if mode == "drain_only" {
            ZeroTrack.shared.setSimulatedOffline(false)
            ZeroTrack.shared.flush()
        } else {
            startWriters()
            startRealtimeWriter()
            startChaos()
        }

        runTelemetryLoop()
    }

    private func startWriters() {
        let numThreads = 4
        let tables = ["mac_click", "mac_feed", "mac_net_perf", "mac_pay"]
        let mult = (mode == "burst") ? 4 : 1
        let perThreadRate = max(1, (baseRate * mult) / numThreads)
        let batchPerTick = max(1, perThreadRate / 20)

        for tIdx in 0..<numThreads {
            let t = Thread {
                var localCount: Int64 = Int64(tIdx * 13)
                while true {
                    let tickStart = DispatchTime.now().uptimeNanoseconds
                    for _ in 0..<batchPerTick {
                        localCount += 1
                        let r = Int(localCount % 100)
                        let prio: FfiPriority
                        let table: String
                        let payload: Data
                        if r < 2 {
                            prio = .critical
                            table = tables[3]
                            payload = self.smallPool[Int(localCount % 64)]
                        } else if r < 20 {
                            prio = .urgent
                            table = tables[2]
                            payload = (r == 5)
                                ? self.bigPool[Int(localCount % 4)]
                                : self.medPool[Int(localCount % 16)]
                        } else {
                            prio = .normal
                            table = tables[Int(localCount % 2)]
                            payload = (r % 17 == 0)
                                ? self.medPool[Int(localCount % 16)]
                                : self.smallPool[Int(localCount % 64)]
                        }

                        let t0 = DispatchTime.now().uptimeNanoseconds
                        let seq = ZeroTrack.shared.track(table: table, payload: payload, priority: prio)
                        let dt = DispatchTime.now().uptimeNanoseconds - t0
                        if seq > 0 {
                            self.counterLock.lock()
                            self.trackedOk += 1
                            if seq > self.maxSeq { self.maxSeq = seq }
                            self.rawBytes += Int64(payload.count)
                            if dt >= 16_600_000 { self.over16Ms += 1 }
                            if self.latCount < self.latSamplesNs.count {
                                self.latSamplesNs[self.latCount] = dt
                                self.latCount += 1
                            }
                            self.counterLock.unlock()
                        }
                    }
                    let elapsedNs = DispatchTime.now().uptimeNanoseconds - tickStart
                    let targetNs: UInt64 = 50_000_000
                    if elapsedNs < targetNs {
                        Thread.sleep(forTimeInterval: Double(targetNs - elapsedNs) / 1_000_000_000.0)
                    }
                }
            }
            t.name = "zt-mac-writer-\(tIdx)"
            t.start()
        }
    }

    private func startRealtimeWriter() {
        guard let handle = self.rtHandle else { return }
        let tid = self.rtTableId
        let t = Thread {
            var count: Int64 = 0
            let batchPerTick = 25 // 25 * 20 Hz = 500 eps steady RTC wait-free stream
            while true {
                let tickStart = DispatchTime.now().uptimeNanoseconds
                let tsMs = Int64(Date().timeIntervalSince1970 * 1000)
                for _ in 0..<batchPerTick {
                    count += 1
                    let payload = (count % 5000 == 0)
                        ? self.rtOversizePayload
                        : self.smallPool[Int(count % 64)]
                    let t0 = DispatchTime.now().uptimeNanoseconds
                    _ = handle.track(tableId: tid, payload: payload, timestampMs: tsMs, laneHint: 0)
                    let dt = DispatchTime.now().uptimeNanoseconds - t0
                    self.rtLock.lock()
                    if dt > 1_000_000 { self.rtOver1Ms += 1 }
                    if self.rtLatCount < self.rtLatSamplesNs.count {
                        self.rtLatSamplesNs[self.rtLatCount] = dt
                        self.rtLatCount += 1
                    }
                    self.rtLock.unlock()
                }
                let elapsedNs = DispatchTime.now().uptimeNanoseconds - tickStart
                let targetNs: UInt64 = 50_000_000
                if elapsedNs < targetNs {
                    Thread.sleep(forTimeInterval: Double(targetNs - elapsedNs) / 1_000_000_000.0)
                }
            }
        }
        t.name = "zt-mac-rt-rtc"
        t.qualityOfService = .userInteractive
        t.start()
    }

    private func startChaos() {
        guard mode == "offline_cycle" else { return }
        let t = Thread {
            var tick = 0
            var offline = false
            while true {
                Thread.sleep(forTimeInterval: 5.0)
                tick += 1
                let wantOffline = ((tick / 6) % 2 == 1) // 30s offline, 30s online
                if wantOffline != offline {
                    offline = wantOffline
                    ZeroTrack.shared.setSimulatedOffline(offline)
                }
            }
        }
        t.name = "zt-mac-chaos"
        t.start()
    }

    private func runTelemetryLoop() {
        var prevTimeNs = DispatchTime.now().uptimeNanoseconds
        var prevTracked: Int64 = 0
        var prevCpuSec = Self.processCpuSeconds()

        while true {
            Thread.sleep(forTimeInterval: 5.0)
            let nowNs = DispatchTime.now().uptimeNanoseconds
            let dtSec = max(0.1, Double(nowNs - prevTimeNs) / 1_000_000_000.0)
            prevTimeNs = nowNs

            counterLock.lock()
            let tOk = trackedOk
            let mSeq = maxSeq
            let rBytes = rawBytes
            let o16 = over16Ms
            let sampleCount = latCount
            var samples = Array(latSamplesNs[0..<sampleCount])
            latCount = 0
            counterLock.unlock()

            let eps = Double(tOk - prevTracked) / dtSec
            prevTracked = tOk

            let curCpuSec = Self.processCpuSeconds()
            let cpu1CorePct = max(0.0, ((curCpuSec - prevCpuSec) / dtSec) * 100.0)
            prevCpuSec = curCpuSec

            var p50 = 0.0, p95 = 0.0, p99 = 0.0
            if !samples.isEmpty {
                samples.sort()
                p50 = Double(samples[samples.count / 2]) / 1000.0
                p95 = Double(samples[min(samples.count - 1, Int(Double(samples.count) * 0.95))]) / 1000.0
                p99 = Double(samples[min(samples.count - 1, Int(Double(samples.count) * 0.99))]) / 1000.0
            }

            let (physBytes, rssBytes) = Self.memoryFootprintBytes()
            let dirBytes = Self.zerotrackDirBytes()
            let ztStats = ZeroTrack.shared.stats()
            let rtStats = ZeroTrack.shared.realtimeStats()

            rtLock.lock()
            let rtO1 = rtOver1Ms
            let rtSCnt = rtLatCount
            var rtSamples = Array(rtLatSamplesNs[0..<rtSCnt])
            rtLatCount = 0
            rtLock.unlock()
            var rtP99 = 0.0, rtMax = 0.0
            if !rtSamples.isEmpty {
                rtSamples.sort()
                rtP99 = Double(rtSamples[min(rtSamples.count - 1, Int(Double(rtSamples.count) * 0.99))]) / 1000.0
                rtMax = Double(rtSamples[rtSamples.count - 1]) / 1000.0
            }

            appendJsonl([
                "event": "heartbeat",
                "ts_ms": Int64(Date().timeIntervalSince1970 * 1000),
                "pid": Int(getpid()),
                "mode": mode,
                "user_id": userId,
                "tracked_ok": tOk,
                "max_seq": mSeq,
                "actual_eps": (eps * 10).rounded() / 10,
                "raw_bytes": rBytes,
                "batches_ok": ztStats.batchesOk,
                "batches_err": ztStats.batchesErr,
                "dup_replays": ztStats.dupReplays,
                "wire_bytes": ztStats.wireBytes,
                "failovers": ztStats.failovers,
                "active_ep": ztStats.activeEndpoint,
                "last_rtt_ms": ztStats.lastRttMs,
                "cpu_1core_pct": (cpu1CorePct * 10).rounded() / 10,
                "phys_kb": Int64(physBytes / 1024),
                "rss_kb": Int64(rssBytes / 1024),
                "dir_bytes": dirBytes,
                "p50_us": (p50 * 10).rounded() / 10,
                "p95_us": (p95 * 10).rounded() / 10,
                "p99_us": (p99 * 10).rounded() / 10,
                "over_16ms": o16,
                "rt_enqueued": rtStats.enqueued,
                "rt_drained": rtStats.drainedCommitted,
                "rt_dropped": rtStats.droppedRingFull + rtStats.droppedOversize + rtStats.droppedContended + rtStats.droppedRateLimited,
                "rt_p99_us": (rtP99 * 100).rounded() / 100,
                "rt_max_us": (rtMax * 100).rounded() / 100,
                "rt_over_1ms": rtO1
            ])
        }
    }

    private func appendJsonl(_ dict: [String: Any]) {
        guard let data = try? JSONSerialization.data(withJSONObject: dict),
              var line = String(data: data, encoding: .utf8) else { return }
        line.append("\n")
        guard let lineData = line.data(using: .utf8) else { return }
        let url = URL(fileURLWithPath: metricsPath)
        if FileManager.default.fileExists(atPath: url.path) {
            if let fh = try? FileHandle(forWritingTo: url) {
                fh.seekToEndOfFile()
                fh.write(lineData)
                fh.closeFile()
            }
        } else {
            try? lineData.write(to: url)
        }
    }

    private static func memoryFootprintBytes() -> (UInt64, UInt64) {
        var vmInfo = task_vm_info_data_t()
        var count = mach_msg_type_number_t(MemoryLayout<task_vm_info_data_t>.stride / MemoryLayout<natural_t>.stride)
        let kr = withUnsafeMutablePointer(to: &vmInfo) {
            $0.withMemoryRebound(to: integer_t.self, capacity: Int(count)) {
                task_info(mach_task_self_, task_flavor_t(TASK_VM_INFO), $0, &count)
            }
        }
        return kr == KERN_SUCCESS ? (vmInfo.phys_footprint, vmInfo.resident_size) : (0, 0)
    }

    private static func processCpuSeconds() -> Double {
        var ru = rusage()
        getrusage(RUSAGE_SELF, &ru)
        let u = Double(ru.ru_utime.tv_sec) + Double(ru.ru_utime.tv_usec) / 1_000_000.0
        let s = Double(ru.ru_stime.tv_sec) + Double(ru.ru_stime.tv_usec) / 1_000_000.0
        return u + s
    }

    private static func zerotrackDirBytes() -> Int64 {
        guard let appSupport = FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask).first else {
            return 0
        }
        let dir = appSupport.appendingPathComponent("zerotrack/proc_macos_soak")
        guard let e = FileManager.default.enumerator(at: dir, includingPropertiesForKeys: [.fileSizeKey]) else {
            return 0
        }
        var total: Int64 = 0
        for case let fileUrl as URL in e {
            if let sz = (try? fileUrl.resourceValues(forKeys: [.fileSizeKey]))?.fileSize {
                total += Int64(sz)
            }
        }
        return total
    }
}

let args = CommandLine.arguments
func arg(_ key: String, _ def: String) -> String {
    if let i = args.firstIndex(of: key), i + 1 < args.count { return args[i + 1] }
    return def
}

let runId = arg("--run-id", "soak_24h_macos_20261127")
let userId = arg("--user-id", "macstudio_soak_24h_macos_20261127")
let mode = arg("--mode", "normal")
let baseRate = Int(arg("--base-rate", "400")) ?? 400
let primary = arg("--primary", "http://127.0.0.1:18900/v1/ingest")
let fallback = arg("--fallback", "http://127.0.0.1:18901/v1/ingest")
let metricsPath = arg("--metrics", "soak_reports/\(runId)/macos_metrics.jsonl")

MacSoakRunner(
    runId: runId,
    userId: userId,
    mode: mode,
    baseRate: baseRate,
    primary: primary,
    fallback: fallback,
    metricsPath: metricsPath
).run()
