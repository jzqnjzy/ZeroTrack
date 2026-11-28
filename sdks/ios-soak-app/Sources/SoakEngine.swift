import Foundation
import UIKit
import Darwin

struct LiveSnapshot {
    var running: Bool = false
    var mode: String = "normal"
    var userId: String = "iphone13pm_soak"
    var runId: String = "ios_default"
    var targetRateEps: Int = 400
    var actualRateEps: Double = 0
    var trackedOk: Int64 = 0
    var maxSeq: Int64 = 0
    var rawBytes: Int64 = 0
    var batchesOk: Int64 = 0
    var batchesErr: Int64 = 0
    var wireBytes: Int64 = 0
    var failovers: Int64 = 0
    var dupReplays: Int64 = 0
    var lastRttMs: Int64 = 0
    var activeEndpoint: String = ""
    var offlineSimulated: Bool = false
    var p50Us: Double = 0
    var p95Us: Double = 0
    var p99Us: Double = 0
    var over16Ms: Int64 = 0
    var cpu1CorePct: Double = 0
    var physFootprintMb: Double = 0
    var rssMb: Double = 0
    var dirKb: Int64 = 0
    var batteryPct: Int = -1
    var thermalState: String = "nominal"
    var pid: Int32 = getpid()
}

final class SoakEngine: ObservableObject {
    static let shared = SoakEngine()

    @Published var snapshot = LiveSnapshot()

    private let stateLock = NSLock()
    private var started = false
    private var writersRunning = false
    private var currentMode = "normal"
    private var currentRunId = "soak_24h_ios_20261127"
    private var currentUserId = "iphone13pm_soak_24h_ios_20261127"
    private var targetBaseRate: Int = 400
    private var offlineSim = false

    private let counterLock = NSLock()
    private var trackedOk: Int64 = 0
    private var maxSeq: Int64 = 0
    private var rawBytes: Int64 = 0
    private var over16Ms: Int64 = 0
    private var latSamplesNs = [UInt64](repeating: 0, count: 4096)
    private var latCount = 0

    // v1.4 Wait-Free Realtime RTC telemetry
    private let rtLock = NSLock()
    private var rtOver1Ms: Int64 = 0
    private var rtLatSamplesNs = [UInt64](repeating: 0, count: 4096)
    private var rtLatCount = 0
    private var rtHandle: ZeroTrackRealtimeHandle?
    private var rtTableId: UInt32 = 0
    private let rtOversizePayload = Data(repeating: 0x5A, count: 4097)

    private var metricsFileUrl: URL?
    private let smallPool: [Data]
    private let medPool: [Data]
    private let bigPool: [Data]

    private init() {
        self.smallPool = (0..<64).map { Self.makePayload(idx: $0, targetBytes: 256) }
        self.medPool = (0..<16).map { Self.makePayload(idx: 1000 + $0, targetBytes: 4096) }
        self.bigPool = (0..<4).map { Self.makePayload(idx: 9000 + $0, targetBytes: 20480) }
    }

    private static func makePayload(idx: Int, targetBytes: Int) -> Data {
        let prefix = "{\"platform\":\"ios\",\"device\":\"iPhone13ProMax\",\"k\":\(idx),\"msg\":\""
        let padLen = max(8, targetBytes - prefix.count - 3)
        let pad = String(repeating: "z", count: padLen)
        return Data("\(prefix)\(pad)\"}".utf8)
    }

    func startFromLaunchArguments() {
        let args = ProcessInfo.processInfo.arguments
        func argVal(_ key: String, defaultVal: String) -> String {
            if let i = args.firstIndex(of: key), i + 1 < args.count {
                return args[i + 1]
            }
            return defaultVal
        }

        let runId = argVal("--run-id", defaultVal: "aws_df_ios_v142")
        let userId = argVal("--user-id", defaultVal: "aws_iphone6s_v142_smoke")
        let mode = argVal("--mode", defaultVal: "aws_smoke_5m")
        let baseRate = Int(argVal("--base-rate", defaultVal: "300")) ?? 300
        let primary = argVal("--primary", defaultVal: "http://127.0.0.1:18900/v1/ingest")
        let fallback = argVal("--fallback", defaultVal: "http://127.0.0.1:18901/v1/ingest")

        configureAndStart(
            runId: runId,
            userId: userId,
            mode: mode,
            baseRate: baseRate,
            primary: primary,
            fallback: fallback
        )
    }

    func configureAndStart(
        runId: String,
        userId: String,
        mode: String,
        baseRate: Int,
        primary: String,
        fallback: String
    ) {
        stateLock.lock()
        if started {
            stateLock.unlock()
            return
        }
        started = true
        currentRunId = runId
        currentUserId = userId
        currentMode = mode
        targetBaseRate = max(10, min(5000, baseRate))
        writersRunning = (mode != "drain_only")
        stateLock.unlock()

        UIDevice.current.isBatteryMonitoringEnabled = true

        let devKey = Data(repeating: 0x42, count: 32)
        let cfg = ZeroTrackConfig(
            endpoint: primary,
            fallbackEndpoints: fallback.isEmpty ? [] : [fallback],
            appId: "zerotrack-ha",
            keyId: 1,
            deviceKey: devKey,
            processTag: "main",
            maxDiskBytes: 20 * 1024 * 1024,
            realtime: ZeroTrackRealtimeConfig(
                enabled: true,
                ringSlots: 1024,
                maxPayloadBytes: 4096,
                laneCount: 1,
                prefaultPages: true
            )
        )
        do {
            try ZeroTrack.shared.start(config: cfg)
            ZeroTrack.shared.setUserId(userId)
            ZeroTrack.shared.setDebugReplayEveryN(25)
            self.rtTableId = try ZeroTrack.shared.registerRealtimeTable("ios_rtc_qos")
            self.rtHandle = ZeroTrack.shared.acquireRealtimeHandle()
        } catch {
            NSLog("[ZT_SMOKE] ZeroTrackSoak init error: \(error)")
        }

        if let docs = FileManager.default.urls(for: .documentDirectory, in: .userDomainMask).first {
            metricsFileUrl = docs.appendingPathComponent("soak_metrics_\(runId).jsonl")
        }

        appendJsonl([
            "event": "ios_boot_start",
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
            startChaosDriver()
        } else {
            startWriterThreads()
            startRealtimeWriters(count: 2)
            startChaosDriver()
        }
        startTelemetryLoop()
    }

    private func startWriterThreads() {
        let numThreads = 4
        let tables = ["ios_click", "ios_feed", "ios_net_perf", "ios_pay"]
        for tIdx in 0..<numThreads {
            let t = Thread { [weak self] in
                guard let self = self else { return }
                var localCount: Int64 = 0
                while true {
                    self.stateLock.lock()
                    let active = self.writersRunning
                    let mode = self.currentMode
                    let baseRate = self.targetBaseRate
                    self.stateLock.unlock()
                    if !active {
                        Thread.sleep(forTimeInterval: 0.2)
                        continue
                    }

                    let mult = (mode == "burst") ? 4 : ((mode == "burst_kill") ? 2 : 1)
                    let perThreadRate = max(1, (baseRate * mult) / numThreads)
                    let batchPerTick = max(1, perThreadRate / 20) // 50ms tick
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
                        let sleepSecs = Double(targetNs - elapsedNs) / 1_000_000_000.0
                        Thread.sleep(forTimeInterval: sleepSecs)
                    }
                }
            }
            t.name = "zt-ios-writer-\(tIdx)"
            t.qualityOfService = .userInitiated
            t.start()
        }
    }

    private func startRealtimeWriters(count: Int) {
        guard let handle = self.rtHandle else { return }
        let tid = self.rtTableId
        let perTick = max(1, 600 / count / 20) // 600 eps total across 2 concurrent RT producers
        for idx in 0..<count {
            let t = Thread { [weak self] in
                guard let self = self else { return }
                var cnt: Int64 = 0
                while true {
                    self.stateLock.lock()
                    let active = self.writersRunning
                    self.stateLock.unlock()
                    if !active {
                        Thread.sleep(forTimeInterval: 0.2)
                        continue
                    }
                    let tickStart = DispatchTime.now().uptimeNanoseconds
                    let tsMs = Int64(Date().timeIntervalSince1970 * 1000)
                    for _ in 0..<perTick {
                        cnt += 1
                        let payload = (cnt % 2000 == 0)
                            ? self.rtOversizePayload
                            : self.smallPool[Int((cnt + Int64(idx)) % 64)]
                        let t0 = DispatchTime.now().uptimeNanoseconds
                        _ = handle.track(tableId: tid, payload: payload, timestampMs: tsMs, laneHint: UInt32(idx))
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
            t.name = "zt-ios-rt-rtc-\(idx)"
            t.qualityOfService = .userInteractive
            t.start()
        }
    }

    private func startChaosDriver() {
        let t = Thread { [weak self] in
            guard let self = self else { return }
            var tick = 0
            while true {
                Thread.sleep(forTimeInterval: 5.0)
                tick += 1
                self.stateLock.lock()
                let mode = self.currentMode
                self.stateLock.unlock()

                if mode == "drain_only" {
                    if tick % 2 == 0 {
                        ZeroTrack.shared.flush()
                    }
                } else if mode == "offline_kill" {
                    let elapsedSec = tick * 5
                    let wantOff = (elapsedSec >= 15 && elapsedSec < 30)
                    self.stateLock.lock()
                    let changed = (wantOff != self.offlineSim)
                    self.offlineSim = wantOff
                    self.stateLock.unlock()
                    if changed {
                        ZeroTrack.shared.setSimulatedOffline(wantOff)
                        if !wantOff { ZeroTrack.shared.flush() }
                    }
                } else if mode == "aws_smoke_5m" {
                    let elapsedSec = tick * 5
                    if elapsedSec >= 60 && elapsedSec < 90 {
                        self.stateLock.lock()
                        self.targetBaseRate = 600 // 2x burst on low-end A9
                        self.stateLock.unlock()
                    } else if elapsedSec >= 120 && elapsedSec < 135 {
                        self.stateLock.lock()
                        self.targetBaseRate = 300
                        let changed = !self.offlineSim
                        self.offlineSim = true
                        self.stateLock.unlock()
                        if changed { ZeroTrack.shared.setSimulatedOffline(true) }
                    } else if elapsedSec >= 135 && elapsedSec < 180 {
                        self.stateLock.lock()
                        let changed = self.offlineSim
                        self.offlineSim = false
                        self.stateLock.unlock()
                        if changed { ZeroTrack.shared.setSimulatedOffline(false) }
                    } else if elapsedSec >= 180 {
                        self.stateLock.lock()
                        let wasOff = self.offlineSim
                        let wasWriting = self.writersRunning
                        self.offlineSim = false
                        self.writersRunning = false
                        self.stateLock.unlock()
                        if wasOff { ZeroTrack.shared.setSimulatedOffline(false) }
                        if wasWriting || elapsedSec % 10 == 0 {
                            ZeroTrack.shared.flush()
                        }
                    }
                } else if mode == "offline_cycle" {
                    // 45s offline buffering, 45s online flush
                    let wantOffline = ((tick / 9) % 2 == 1)
                    self.stateLock.lock()
                    let changed = (wantOffline != self.offlineSim)
                    self.offlineSim = wantOffline
                    self.stateLock.unlock()
                    if changed {
                        ZeroTrack.shared.setSimulatedOffline(wantOffline)
                    }
                } else {
                    self.stateLock.lock()
                    let wasOff = self.offlineSim
                    self.offlineSim = false
                    self.stateLock.unlock()
                    if wasOff {
                        ZeroTrack.shared.setSimulatedOffline(false)
                    }
                }
            }
        }
        t.name = "zt-ios-chaos"
        t.qualityOfService = .utility
        t.start()
    }

    private func startTelemetryLoop() {
        let t = Thread { [weak self] in
            guard let self = self else { return }
            var prevTimeNs = DispatchTime.now().uptimeNanoseconds
            var prevTracked: Int64 = 0
            var prevCpuSec = Self.processCpuSeconds()

            while true {
                Thread.sleep(forTimeInterval: 5.0)
                let nowNs = DispatchTime.now().uptimeNanoseconds
                let dtSec = max(0.1, Double(nowNs - prevTimeNs) / 1_000_000_000.0)
                prevTimeNs = nowNs

                self.counterLock.lock()
                let tOk = self.trackedOk
                let mSeq = self.maxSeq
                let rBytes = self.rawBytes
                let o16 = self.over16Ms
                let sampleCount = self.latCount
                var samples = Array(self.latSamplesNs[0..<sampleCount])
                self.latCount = 0
                self.counterLock.unlock()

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
                let batLvl = UIDevice.current.batteryLevel
                let batPct = batLvl >= 0 ? Int(batLvl * 100) : -1
                let thermal = Self.thermalString()

                self.stateLock.lock()
                let mode = self.currentMode
                let runId = self.currentRunId
                let userId = self.currentUserId
                let baseRate = self.targetBaseRate
                let offSim = self.offlineSim
                self.stateLock.unlock()

                let snap = LiveSnapshot(
                    running: true,
                    mode: mode,
                    userId: userId,
                    runId: runId,
                    targetRateEps: mode == "burst" ? baseRate * 4 : baseRate,
                    actualRateEps: (eps * 10).rounded() / 10,
                    trackedOk: tOk,
                    maxSeq: mSeq,
                    rawBytes: rBytes,
                    batchesOk: ztStats.batchesOk,
                    batchesErr: ztStats.batchesErr,
                    wireBytes: ztStats.wireBytes,
                    failovers: ztStats.failovers,
                    dupReplays: ztStats.dupReplays,
                    lastRttMs: ztStats.lastRttMs,
                    activeEndpoint: ztStats.activeEndpoint,
                    offlineSimulated: offSim,
                    p50Us: (p50 * 10).rounded() / 10,
                    p95Us: (p95 * 10).rounded() / 10,
                    p99Us: (p99 * 10).rounded() / 10,
                    over16Ms: o16,
                    cpu1CorePct: (cpu1CorePct * 10).rounded() / 10,
                    physFootprintMb: (Double(physBytes) / 1048576.0 * 100).rounded() / 100,
                    rssMb: (Double(rssBytes) / 1048576.0 * 100).rounded() / 100,
                    dirKb: dirBytes / 1024,
                    batteryPct: batPct,
                    thermalState: thermal,
                    pid: getpid()
                )

                DispatchQueue.main.async {
                    self.snapshot = snap
                }

                let rtStats = ZeroTrack.shared.realtimeStats()
                self.rtLock.lock()
                let rtO1 = self.rtOver1Ms
                let rtSCnt = self.rtLatCount
                var rtSamples = Array(self.rtLatSamplesNs[0..<rtSCnt])
                self.rtLatCount = 0
                self.rtLock.unlock()
                var rtP50 = 0.0, rtP99 = 0.0, rtMax = 0.0
                if !rtSamples.isEmpty {
                    rtSamples.sort()
                    rtP50 = Double(rtSamples[rtSamples.count / 2]) / 1000.0
                    rtP99 = Double(rtSamples[min(rtSamples.count - 1, Int(Double(rtSamples.count) * 0.99))]) / 1000.0
                    rtMax = Double(rtSamples[rtSamples.count - 1]) / 1000.0
                }

                self.appendJsonl([
                    "event": "heartbeat",
                    "ts_ms": Int64(Date().timeIntervalSince1970 * 1000),
                    "pid": Int(snap.pid),
                    "mode": snap.mode,
                    "user_id": snap.userId,
                    "tracked_ok": snap.trackedOk,
                    "max_seq": snap.maxSeq,
                    "actual_eps": snap.actualRateEps,
                    "raw_bytes": snap.rawBytes,
                    "batches_ok": snap.batchesOk,
                    "batches_err": snap.batchesErr,
                    "dup_replays": snap.dupReplays,
                    "wire_bytes": snap.wireBytes,
                    "failovers": snap.failovers,
                    "active_ep": snap.activeEndpoint,
                    "last_rtt_ms": snap.lastRttMs,
                    "cpu_1core_pct": snap.cpu1CorePct,
                    "phys_kb": Int64(physBytes / 1024),
                    "rss_kb": Int64(rssBytes / 1024),
                    "dir_bytes": dirBytes,
                    "p50_us": snap.p50Us,
                    "p95_us": snap.p95Us,
                    "p99_us": snap.p99Us,
                    "over_16ms": snap.over16Ms,
                    "rt_enqueued": rtStats.enqueued,
                    "rt_drained": rtStats.drainedCommitted,
                    "rt_dropped": rtStats.droppedRingFull + rtStats.droppedOversize + rtStats.droppedContended + rtStats.droppedRateLimited,
                    "rt_p50_us": (rtP50 * 100).rounded() / 100,
                    "rt_p99_us": (rtP99 * 100).rounded() / 100,
                    "rt_max_us": (rtMax * 100).rounded() / 100,
                    "rt_over_1ms": rtO1,
                    "bat_pct": snap.batteryPct,
                    "thermal": snap.thermalState
                ])
            }
        }
        t.name = "zt-ios-telemetry"
        t.qualityOfService = .utility
        t.start()
    }

    private func appendJsonl(_ dict: [String: Any]) {
        guard let data = try? JSONSerialization.data(withJSONObject: dict),
              var line = String(data: data, encoding: .utf8) else { return }
        NSLog("[ZT_SMOKE] %@", line)
        guard let url = metricsFileUrl else { return }
        line.append("\n")
        guard let lineData = line.data(using: .utf8) else { return }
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
        if kr == KERN_SUCCESS {
            return (vmInfo.phys_footprint, vmInfo.resident_size)
        }
        return (0, 0)
    }

    private static func processCpuSeconds() -> Double {
        var threadsList: thread_act_array_t?
        var threadsCount: mach_msg_type_number_t = 0
        guard task_threads(mach_task_self_, &threadsList, &threadsCount) == KERN_SUCCESS,
              let list = threadsList else {
            return 0
        }
        defer {
            let size = vm_size_t(Int(threadsCount) * MemoryLayout<thread_t>.stride)
            vm_deallocate(mach_task_self_, vm_address_t(bitPattern: list), size)
        }
        var totalSec = 0.0
        for i in 0..<Int(threadsCount) {
            var info = thread_basic_info()
            var infoCount = mach_msg_type_number_t(THREAD_INFO_MAX)
            let kr = withUnsafeMutablePointer(to: &info) {
                $0.withMemoryRebound(to: integer_t.self, capacity: Int(infoCount)) {
                    thread_info(list[i], thread_flavor_t(THREAD_BASIC_INFO), $0, &infoCount)
                }
            }
            if kr == KERN_SUCCESS && (info.flags & TH_FLAGS_IDLE) == 0 {
                totalSec += Double(info.user_time.seconds) + Double(info.user_time.microseconds) / 1_000_000.0
                totalSec += Double(info.system_time.seconds) + Double(info.system_time.microseconds) / 1_000_000.0
            }
        }
        return totalSec
    }

    private static func zerotrackDirBytes() -> Int64 {
        guard let appSupport = FileManager.default.urls(for: .applicationSupportDirectory, in: .userDomainMask).first else {
            return 0
        }
        let dir = appSupport.appendingPathComponent("zerotrack")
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

    private static func thermalString() -> String {
        switch ProcessInfo.processInfo.thermalState {
        case .nominal: return "nominal"
        case .fair: return "fair"
        case .serious: return "serious"
        case .critical: return "critical"
        @unknown default: return "unknown"
        }
    }
}
