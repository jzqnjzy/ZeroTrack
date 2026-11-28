import Foundation
import Network
#if canImport(UIKit)
import UIKit
#endif
#if os(iOS) && canImport(BackgroundTasks)
import BackgroundTasks
#endif

@_silgen_name("zt_fast_track_c")
private func zt_fast_track_c(
    _ handleId: UInt64,
    _ tablePtr: UnsafePointer<UInt8>,
    _ tableLen: Int,
    _ payloadPtr: UnsafePointer<UInt8>?,
    _ payloadLen: Int,
    _ priority: UInt8
) -> Int64

@_silgen_name("zt_uniffi_acquire_realtime")
private func zt_uniffi_acquire_realtime(_ handleId: UInt64) -> UnsafeMutableRawPointer?

@_silgen_name("zt_uniffi_realtime_close_admission")
private func zt_uniffi_realtime_close_admission(_ rt: UnsafeMutableRawPointer?)

@_silgen_name("zt_uniffi_realtime_release")
private func zt_uniffi_realtime_release(_ rt: UnsafeMutableRawPointer?)

@_silgen_name("zt_uniffi_track_realtime_id_c")
private func zt_uniffi_track_realtime_id_c(
    _ rt: UnsafeMutableRawPointer?,
    _ tableId: UInt32,
    _ payloadPtr: UnsafePointer<UInt8>?,
    _ payloadLen: Int,
    _ timestampMs: Int64,
    _ laneHint: UInt32
) -> Int32

@_silgen_name("zt_uniffi_track_realtime_c")
private func zt_uniffi_track_realtime_c(
    _ rt: UnsafeMutableRawPointer?,
    _ tablePtr: UnsafePointer<UInt8>,
    _ tableLen: Int,
    _ payloadPtr: UnsafePointer<UInt8>?,
    _ payloadLen: Int,
    _ timestampMs: Int64,
    _ laneHint: UInt32
) -> Int32

private func mapRealtimeStatus(_ code: Int32) -> FfiRealtimePushStatus {
    switch code {
    case 0: return .enqueued
    case 1: return .droppedRingFull
    case 2: return .droppedOversize
    case 3: return .droppedContended
    case 4: return .droppedConsentDisabled
    case 5: return .droppedInvalidArg
    case 6: return .closed
    default: return .notEnabled
    }
}

public struct ZeroTrackRealtimeConfig {
    public let enabled: Bool
    public let ringSlots: UInt32
    public let maxPayloadBytes: UInt32
    public let laneCount: UInt8
    public let prefaultPages: Bool
    public let maxCasRetries: UInt8
    public let drainBatchSize: UInt32
    public let drainActiveIntervalMs: UInt32
    public let drainIdleIntervalMs: UInt32
    public let maxEventsPerSec: UInt32
    public let maxBytesPerSec: UInt32
    public let dropSummaryIntervalMs: UInt32

    public init(
        enabled: Bool = true,
        ringSlots: UInt32 = 1024,
        maxPayloadBytes: UInt32 = 4096,
        laneCount: UInt8 = 1,
        prefaultPages: Bool = true,
        maxCasRetries: UInt8 = 8,
        drainBatchSize: UInt32 = 128,
        drainActiveIntervalMs: UInt32 = 10,
        drainIdleIntervalMs: UInt32 = 50,
        maxEventsPerSec: UInt32 = 2000,
        maxBytesPerSec: UInt32 = 1024 * 1024,
        dropSummaryIntervalMs: UInt32 = 10_000
    ) {
        self.enabled = enabled
        self.ringSlots = ringSlots
        self.maxPayloadBytes = maxPayloadBytes
        self.laneCount = laneCount
        self.prefaultPages = prefaultPages
        self.maxCasRetries = maxCasRetries
        self.drainBatchSize = drainBatchSize
        self.drainActiveIntervalMs = drainActiveIntervalMs
        self.drainIdleIntervalMs = drainIdleIntervalMs
        self.maxEventsPerSec = maxEventsPerSec
        self.maxBytesPerSec = maxBytesPerSec
        self.dropSummaryIntervalMs = dropSummaryIntervalMs
    }

    internal func toFfi() -> FfiRealtimeConfig {
        FfiRealtimeConfig(
            enabled: enabled,
            ringSlots: ringSlots,
            maxPayloadBytes: maxPayloadBytes,
            laneCount: laneCount,
            prefaultPages: prefaultPages,
            maxCasRetries: maxCasRetries,
            drainBatchSize: drainBatchSize,
            drainActiveIntervalMs: drainActiveIntervalMs,
            drainIdleIntervalMs: drainIdleIntervalMs,
            maxEventsPerSec: maxEventsPerSec,
            maxBytesPerSec: maxBytesPerSec,
            dropSummaryIntervalMs: dropSummaryIntervalMs
        )
    }
}

/// Decoupled, RAII-managed Tier-1 wait-free realtime producer handle.
/// Safe to pass `rawPointer` directly into C/C++ RTC audio/video threads.
public final class ZeroTrackRealtimeHandle {
    private let ptrLock = NSLock()
    private var ptr: UnsafeMutableRawPointer?

    internal init(rawPointer: UnsafeMutableRawPointer) {
        self.ptr = rawPointer
    }

    /// Raw opaque pointer compatible with `zt_uniffi_track_realtime_id_c` for C/C++ RTC threads.
    public var rawPointer: UnsafeMutableRawPointer? {
        ptrLock.lock()
        let p = ptr
        ptrLock.unlock()
        return p
    }

    public func closeAdmission() {
        ptrLock.lock()
        let p = ptr
        ptrLock.unlock()
        if let p = p {
            zt_uniffi_realtime_close_admission(p)
        }
    }

    @discardableResult
    public func track(
        tableId: UInt32,
        payload: Data,
        timestampMs: Int64 = Int64(Date().timeIntervalSince1970 * 1000),
        laneHint: UInt32 = 0
    ) -> FfiRealtimePushStatus {
        guard let p = ptr else { return .closed }
        let code: Int32 = payload.withUnsafeBytes { raw in
            let base = raw.bindMemory(to: UInt8.self).baseAddress
            return zt_uniffi_track_realtime_id_c(p, tableId, base, payload.count, timestampMs, laneHint)
        }
        return mapRealtimeStatus(code)
    }

    @discardableResult
    public func track(
        table: String,
        payload: Data,
        timestampMs: Int64 = Int64(Date().timeIntervalSince1970 * 1000),
        laneHint: UInt32 = 0
    ) -> FfiRealtimePushStatus {
        guard let p = ptr else { return .closed }
        var tStr = table
        let code: Int32 = tStr.withUTF8 { tBuf in
            guard let tBase = tBuf.baseAddress else { return 5 }
            return payload.withUnsafeBytes { raw in
                let pBase = raw.bindMemory(to: UInt8.self).baseAddress
                return zt_uniffi_track_realtime_c(
                    p, tBase, tBuf.count, pBase, payload.count, timestampMs, laneHint
                )
            }
        }
        return mapRealtimeStatus(code)
    }

    deinit {
        ptrLock.lock()
        let p = ptr
        ptr = nil
        ptrLock.unlock()
        if let p = p {
            zt_uniffi_realtime_release(p)
        }
    }
}

private final class ZeroTrackWakeBridge: FfiWakeCallback {
    private let callback: () -> Void
    init(_ callback: @escaping () -> Void) {
        self.callback = callback
    }
    func onWake() {
        callback()
    }
}

public struct ZeroTrackStats {
    public let batchesOk: Int64
    public let batchesErr: Int64
    public let wireBytes: Int64
    public let failovers: Int64
    public let dupReplays: Int64
    public let lastRttMs: Int64
    public let activeEndpoint: String
}

public struct ZeroTrackConfig {
    public let endpoint: String
    public let fallbackEndpoints: [String]
    public let appId: String
    public let keyId: UInt16
    public let deviceKey: Data
    public let configVerifyPubKey: Data?
    public let processTag: String
    /// Local encrypted storage quota threshold in bytes (clamped to 2 MiB..100 MiB, default 20 MiB).
    public let maxDiskBytes: UInt64
    /// Maximum concurrent in-flight upload window under Wi-Fi/Ethernet (clamped 1..4, default 3).
    public let maxUploadConcurrency: UInt8
    public let authTokenProvider: (() -> Data?)?
    /// Optional wait-free realtime channel config (`nil` = disabled, zero extra RAM / threads).
    public let realtime: ZeroTrackRealtimeConfig?
    /// On macOS desktop, ignore system Low Power Mode by default so AC-powered machines aren't throttled.
    public let respectLowPowerModeOnDesktop: Bool

    public init(
        endpoint: String,
        fallbackEndpoints: [String] = [],
        appId: String,
        keyId: UInt16 = 1,
        deviceKey: Data,
        configVerifyPubKey: Data? = nil,
        processTag: String = "main",
        maxDiskBytes: UInt64 = 20 * 1024 * 1024,
        maxUploadConcurrency: UInt8 = 3,
        authTokenProvider: (() -> Data?)? = nil,
        realtime: ZeroTrackRealtimeConfig? = nil,
        respectLowPowerModeOnDesktop: Bool = false
    ) {
        self.endpoint = endpoint
        self.fallbackEndpoints = fallbackEndpoints
        self.appId = appId
        self.keyId = keyId
        self.deviceKey = deviceKey
        self.configVerifyPubKey = configVerifyPubKey
        self.processTag = processTag
        self.maxDiskBytes = maxDiskBytes
        self.maxUploadConcurrency = maxUploadConcurrency
        self.authTokenProvider = authTokenProvider
        self.realtime = realtime
        self.respectLowPowerModeOnDesktop = respectLowPowerModeOnDesktop
    }
}

/// Prepares `Library/Application Support/zerotrack` with:
/// 1. `isExcludedFromBackup = true` (prevents iCloud copying `install_id` to new devices!)
/// 2. `NSFileProtectionCompleteUntilFirstUserAuthentication` (safe background reads while locked)
public enum ZeroTrackStoragePaths {
    public static func prepareProtectedRootDirectory() throws -> String {
        let fm = FileManager.default
        let appSupport = try fm.url(
            for: .applicationSupportDirectory,
            in: .userDomainMask,
            appropriateFor: nil,
            create: true
        )
        var dirUrl = appSupport.appendingPathComponent("zerotrack", isDirectory: true)
        if !fm.fileExists(atPath: dirUrl.path) {
            try fm.createDirectory(at: dirUrl, withIntermediateDirectories: true)
        }
        var resValues = URLResourceValues()
        resValues.isExcludedFromBackup = true
        try dirUrl.setResourceValues(resValues)

        #if os(iOS)
        try fm.setAttributes(
            [.protectionKey: FileProtectionType.completeUntilFirstUserAuthentication],
            ofItemAtPath: dirUrl.path
        )
        #endif
        return dirUrl.path
    }
}

/// Official ZeroTrack Apple/iOS thin shell.
/// Application code calls `ZeroTrack.shared.start(config:)` and `ZeroTrack.shared.track(...)`.
/// Uses direct C fast-path (`zt_fast_track_c`), non-blocking URLSession (1..4 concurrent in-flight
/// batches with zero extra worker threads), NWPathMonitor, UIApplication background task flush,
/// and optional iOS 13+ BGProcessingTask opportunistic drain.
public final class ZeroTrack {
    public static let shared = ZeroTrack()

    private let stateLock = NSLock()
    private var client: ZeroTrackClient?
    private var clientGeneration: UInt64 = 0
    private var fastHandleId: UInt64 = 0
    private var currentConfig: ZeroTrackConfig?
    private var running = false

    private let wakeCond = NSCondition()
    private var lastWakeGen: UInt64 = 0
    private var driverInIdle = false
    private var lastNonCriticalWakeMs: Int64 = 0
    private let wakeThrottleLock = NSLock()

    private var currentNet: FfiNetworkType = .wifi
    private var currentLife: FfiAppLifecycle = .foreground
    private var simulatedOffline = false
    private var debugReplayEveryN: Int64 = 0

    private let statsLock = NSLock()
    private var statBatchesOk: Int64 = 0
    private var statBatchesErr: Int64 = 0
    private var statWireBytes: Int64 = 0
    private var statFailovers: Int64 = 0
    private var statDupReplays: Int64 = 0
    private var statLastRttMs: Int64 = 0
    private var lastDispatchedEndpoint: String = ""
    private var dispatchCounter: Int64 = 0

    /// Tracks active asynchronous `URLSessionDataTask`s keyed by `(clientGen, leaseGen)` so
    /// completion, cancellation, and background expiration go through one idempotent exit.
    private struct ActiveTaskKey: Hashable {
        let clientGen: UInt64
        let leaseGen: UInt64
    }
    private let tasksLock = NSLock()
    private var activeTasks: [ActiveTaskKey: URLSessionDataTask] = [:]

    #if os(iOS) && canImport(BackgroundTasks)
    private var bgTaskIdentifier: String?
    private var bgMinPendingBytes: UInt64 = 256 * 1024
    private var bgRequiresExternalPower: Bool = false
    #endif

    private var pathMonitor: NWPathMonitor?
    private let monitorQueue = DispatchQueue(label: "com.zerotrack.netmonitor", qos: .utility)
    private let bgFlushQueue = DispatchQueue(label: "com.zerotrack.bgflush", qos: .utility)
    private let urlSession: URLSession

    private init() {
        let cfg = URLSessionConfiguration.ephemeral
        cfg.httpMaximumConnectionsPerHost = 4
        cfg.requestCachePolicy = .reloadIgnoringLocalCacheData
        cfg.urlCache = nil
        cfg.waitsForConnectivity = false
        cfg.allowsCellularAccess = true
        cfg.timeoutIntervalForRequest = 20
        cfg.timeoutIntervalForResource = 35
        self.urlSession = URLSession(configuration: cfg)
    }

    public func start(config: ZeroTrackConfig) throws {
        stateLock.lock()
        if client != nil {
            stateLock.unlock()
            return
        }
        stateLock.unlock()

        let rootDir = try ZeroTrackStoragePaths.prepareProtectedRootDirectory()
        let ffiCfg = FfiConfig(
            rootDir: rootDir,
            processTag: config.processTag,
            appId: config.appId,
            endpointUrl: config.endpoint,
            fallbackEndpoints: config.fallbackEndpoints,
            keyId: config.keyId,
            deviceKey: config.deviceKey,
            configVerifyPubKey: config.configVerifyPubKey,
            maxDiskBytes: config.maxDiskBytes
        )
        let c: ZeroTrackClient
        if let rt = config.realtime, rt.enabled {
            c = try ZeroTrackClient.openWithRealtime(config: ffiCfg, realtime: rt.toFfi())
        } else {
            c = try ZeroTrackClient.open(config: ffiCfg)
        }
        c.setMaxUploadConcurrency(maxConcurrency: config.maxUploadConcurrency)
        c.setWakeCallback(cb: ZeroTrackWakeBridge { [weak self] in
            self?.signalWake()
        })
        let hid = c.fastTrackHandleId()

        stateLock.lock()
        self.client = c
        self.clientGeneration &+= 1
        let gen = self.clientGeneration
        self.fastHandleId = hid
        self.currentConfig = config
        self.running = true
        stateLock.unlock()

        registerSystemObservers()
        startDriverThread(client: c, clientGen: gen)
    }

    public func setUserId(_ userId: String) {
        stateLock.lock()
        let c = client
        stateLock.unlock()
        c?.setUserId(userId: userId)
    }

    public func setConsent(_ enabled: Bool) {
        stateLock.lock()
        let c = client
        stateLock.unlock()
        c?.setConsent(enabled: enabled)
        signalWake()
    }

    public func setEndpoints(primary: String, fallbacks: [String] = []) {
        stateLock.lock()
        let c = client
        stateLock.unlock()
        c?.setEndpoints(primary: primary, fallbacks: fallbacks)
        signalWake()
    }

    public func setMaxUploadConcurrency(_ maxConcurrency: UInt8) {
        stateLock.lock()
        let c = client
        stateLock.unlock()
        c?.setMaxUploadConcurrency(maxConcurrency: maxConcurrency)
        signalWake()
    }

    public func activeEndpoint() -> String {
        stateLock.lock()
        let c = client
        stateLock.unlock()
        return c?.activeEndpoint() ?? ""
    }

    public func setSimulatedOffline(_ offline: Bool) {
        stateLock.lock()
        simulatedOffline = offline
        let c = client
        let net: FfiNetworkType = offline ? .offline : currentNet
        let life = currentLife
        let respectDesktopLp = currentConfig?.respectLowPowerModeOnDesktop ?? false
        stateLock.unlock()
        c?.updateEnv(env: FfiEnvState(
            network: net,
            lifecycle: life,
            lowPowerMode: effectiveLowPowerMode(respectDesktopLowPower: respectDesktopLp)
        ))
        signalWake()
    }

    public func registerRealtimeTable(_ tableName: String) throws -> UInt32 {
        stateLock.lock()
        let c = client
        stateLock.unlock()
        guard let client = c else {
            throw FfiError.InvalidArg(msg: "ZeroTrack not started")
        }
        return try client.registerRealtimeTable(tableName: tableName)
    }

    public func acquireRealtimeHandle() -> ZeroTrackRealtimeHandle? {
        let hid = fastHandleId
        guard hid > 0, let ptr = zt_uniffi_acquire_realtime(hid) else { return nil }
        return ZeroTrackRealtimeHandle(rawPointer: ptr)
    }

    @discardableResult
    public func trackRealtime(
        table: String,
        payload: Data,
        timestampMs: Int64 = Int64(Date().timeIntervalSince1970 * 1000),
        laneHint: UInt32 = 0
    ) -> FfiRealtimePushStatus {
        stateLock.lock()
        let c = client
        stateLock.unlock()
        guard let client = c else { return .notEnabled }
        return client.trackRealtime(
            tableName: table,
            payload: payload,
            timestampMs: timestampMs,
            laneHint: laneHint
        )
    }

    @discardableResult
    public func trackRealtime(
        tableId: UInt32,
        payload: Data,
        timestampMs: Int64 = Int64(Date().timeIntervalSince1970 * 1000),
        laneHint: UInt32 = 0
    ) -> FfiRealtimePushStatus {
        stateLock.lock()
        let c = client
        stateLock.unlock()
        guard let client = c else { return .notEnabled }
        return client.trackRealtimeId(
            tableId: tableId,
            payload: payload,
            timestampMs: timestampMs,
            laneHint: laneHint
        )
    }

    public func realtimeStats() -> FfiRealtimeStats {
        stateLock.lock()
        let c = client
        stateLock.unlock()
        return c?.realtimeStats() ?? FfiRealtimeStats(
            enqueued: 0,
            drainedCommitted: 0,
            droppedRingFull: 0,
            droppedOversize: 0,
            droppedContended: 0,
            droppedConsentDisabled: 0,
            droppedClosed: 0,
            droppedInvalidArg: 0,
            droppedRateLimited: 0,
            droppedFiltered: 0,
            droppedStoreErr: 0,
            ringCapacity: 0,
            highWatermark: 0
        )
    }

    public func setDebugReplayEveryN(_ everyN: Int64) {
        stateLock.lock()
        debugReplayEveryN = max(0, everyN)
        stateLock.unlock()
    }

    public func flush() {
        stateLock.lock()
        let c = client
        stateLock.unlock()
        c?.flush()
        signalWake()
    }

    public func purgeAll(resetInstallId: Bool = false) {
        cancelAllActiveTasks()
        stateLock.lock()
        let c = client
        stateLock.unlock()
        _ = try? c?.purgeAll(resetInstallId: resetInstallId)
        signalWake()
    }

    public func stats() -> ZeroTrackStats {
        statsLock.lock()
        let ok = statBatchesOk
        let err = statBatchesErr
        let wire = statWireBytes
        let fo = statFailovers
        let dup = statDupReplays
        let rtt = statLastRttMs
        statsLock.unlock()
        return ZeroTrackStats(
            batchesOk: ok,
            batchesErr: err,
            wireBytes: wire,
            failovers: fo,
            dupReplays: dup,
            lastRttMs: rtt,
            activeEndpoint: activeEndpoint()
        )
    }

    #if os(iOS) && canImport(BackgroundTasks)
    /// Opt-in iOS 13+ opportunistic background drain using `BGProcessingTask`.
    /// Call once during `application(_:didFinishLaunchingWithOptions:)` BEFORE launch returns.
    /// Host app Info.plist must include `UIBackgroundModes = ["processing"]` and
    /// `BGTaskSchedulerPermittedIdentifiers = [identifier]`.
    @available(iOS 13.0, *)
    public func registerBackgroundDrainTask(
        identifier: String = "com.zerotrack.drain",
        minPendingBytes: UInt64 = 256 * 1024,
        requiresExternalPower: Bool = false
    ) {
        stateLock.lock()
        self.bgTaskIdentifier = identifier
        self.bgMinPendingBytes = minPendingBytes
        self.bgRequiresExternalPower = requiresExternalPower
        stateLock.unlock()

        BGTaskScheduler.shared.register(forTaskWithIdentifier: identifier, using: bgFlushQueue) { [weak self] task in
            guard let procTask = task as? BGProcessingTask else {
                task.setTaskCompleted(success: false)
                return
            }
            self?.handleBackgroundProcessingTask(procTask)
        }
    }

    @available(iOS 13.0, *)
    private func scheduleBackgroundDrainIfNeeded() {
        stateLock.lock()
        let ident = bgTaskIdentifier
        let minBytes = bgMinPendingBytes
        let reqPower = bgRequiresExternalPower
        let c = client
        stateLock.unlock()
        guard let identifier = ident, let c = c else { return }
        // `minPendingBytes` is ONLY a scheduling threshold (Core-only so paused BestEffort never stalls BG!)
        guard c.corePendingBytes() >= minBytes else { return }

        let req = BGProcessingTaskRequest(identifier: identifier)
        req.requiresNetworkConnectivity = true
        req.requiresExternalPower = reqPower
        _ = try? BGTaskScheduler.shared.submit(req)
    }

    @available(iOS 13.0, *)
    private func handleBackgroundProcessingTask(_ task: BGProcessingTask) {
        let completionLock = NSLock()
        var completed = false
        let finishOnce: (Bool) -> Void = { success in
            completionLock.lock()
            let already = completed
            completed = true
            completionLock.unlock()
            if !already {
                task.setTaskCompleted(success: success)
            }
        }

        task.expirationHandler = { [weak self] in
            self?.cancelAllActiveTasks()
            self?.scheduleBackgroundDrainIfNeeded()
            finishOnce(false)
        }

        stateLock.lock()
        self.currentLife = .background
        let c = self.client
        stateLock.unlock()
        guard let client = c else {
            finishOnce(true)
            return
        }
        self.pushEnv()
        client.flush()
        self.signalWake()

        // Opportunistically wait until coordinator drains to 0 pending bytes or expiration cancels us.
        let deadline = Date(timeIntervalSinceNow: 25.0)
        while Date() < deadline {
            completionLock.lock()
            let isDone = completed
            completionLock.unlock()
            if isDone { return }

            if client.corePendingBytes() == 0 && client.inFlightCount() == 0 {
                finishOnce(true)
                return
            }
            Thread.sleep(forTimeInterval: 0.2)
        }
        let drained = (client.corePendingBytes() == 0 && client.inFlightCount() == 0)
        if !drained {
            scheduleBackgroundDrainIfNeeded()
        }
        finishOnce(drained)
    }
    #endif

    @discardableResult
    public func track(table: String, payload: Data, priority: FfiPriority = .normal) -> Int64 {
        let hid = fastHandleId
        var seq: Int64 = -1
        if hid > 0 {
            let pByte: UInt8
            switch priority {
            case .critical: pByte = 0
            case .urgent: pByte = 1
            case .normal: pByte = 2
            }
            var tStr = table
            seq = tStr.withUTF8 { tBuf in
                guard let tBase = tBuf.baseAddress else { return -1 }
                return payload.withUnsafeBytes { pRaw in
                    let pPtr = pRaw.bindMemory(to: UInt8.self).baseAddress
                    return zt_fast_track_c(hid, tBase, tBuf.count, pPtr, payload.count, pByte)
                }
            }
        } else {
            stateLock.lock()
            let c = client
            stateLock.unlock()
            if let c = c, let s = try? c.track(tableName: table, payload: payload, priority: priority) {
                seq = Int64(s)
            }
        }

        if seq > 0 {
            if priority == .critical {
                signalWake()
            } else {
                // Single lightweight lock checks BOTH driverInIdle (true ONLY in .idle, never .wait)
                // and the 200ms non-critical throttle without ever contending on wakeCond.
                let nowMs = Int64(Date().timeIntervalSince1970 * 1000)
                wakeThrottleLock.lock()
                let shouldWake = driverInIdle || (nowMs - lastNonCriticalWakeMs) >= 200
                if shouldWake {
                    lastNonCriticalWakeMs = nowMs
                }
                wakeThrottleLock.unlock()
                if shouldWake {
                    signalWake()
                }
            }
        }
        return seq
    }

    private func signalWake() {
        wakeCond.lock()
        lastWakeGen &+= 1
        wakeCond.broadcast()
        wakeCond.unlock()
    }

    private func effectiveLowPowerMode(respectDesktopLowPower: Bool) -> Bool {
        #if os(macOS)
        if !respectDesktopLowPower {
            return false
        }
        #endif
        return ProcessInfo.processInfo.isLowPowerModeEnabled
    }

    private func pushEnv() {
        stateLock.lock()
        let c = client
        let net: FfiNetworkType = simulatedOffline ? .offline : currentNet
        let life = currentLife
        let respectDesktopLp = currentConfig?.respectLowPowerModeOnDesktop ?? false
        stateLock.unlock()
        c?.updateEnv(env: FfiEnvState(
            network: net,
            lifecycle: life,
            lowPowerMode: effectiveLowPowerMode(respectDesktopLowPower: respectDesktopLp)
        ))
        signalWake()
    }

    private func cancelAllActiveTasks() {
        tasksLock.lock()
        let tasks = Array(activeTasks.values)
        activeTasks.removeAll()
        tasksLock.unlock()
        for t in tasks {
            t.cancel()
        }
    }

    private func registerSystemObservers() {
        let monitor = NWPathMonitor()
        monitor.pathUpdateHandler = { [weak self] path in
            guard let self = self else { return }
            let net: FfiNetworkType
            if path.status != .satisfied {
                net = .offline
            } else if path.usesInterfaceType(.wifi) {
                net = .wifi
            } else if path.usesInterfaceType(.wiredEthernet) {
                net = .ethernet
            } else if path.usesInterfaceType(.cellular) {
                net = path.isConstrained ? .cellularSlow : .cellularFast
            } else {
                net = .wifi
            }
            self.stateLock.lock()
            self.currentNet = net
            self.stateLock.unlock()
            self.pushEnv()
        }
        monitor.start(queue: monitorQueue)
        self.pathMonitor = monitor

        NotificationCenter.default.addObserver(
            forName: .NSProcessInfoPowerStateDidChange,
            object: nil,
            queue: nil
        ) { [weak self] _ in
            self?.pushEnv()
        }

        #if canImport(UIKit)
        NotificationCenter.default.addObserver(
            forName: UIApplication.willEnterForegroundNotification,
            object: nil,
            queue: nil
        ) { [weak self] _ in
            guard let self = self else { return }
            self.stateLock.lock()
            self.currentLife = .foreground
            self.stateLock.unlock()
            self.pushEnv()
        }

        NotificationCenter.default.addObserver(
            forName: UIApplication.didEnterBackgroundNotification,
            object: nil,
            queue: nil
        ) { [weak self] _ in
            guard let self = self else { return }
            // Acquire background assertion FIRST, then seal/flush off main thread with single-exit lock!
            let bgLock = NSLock()
            var bgTask: UIBackgroundTaskIdentifier = .invalid
            let endBgOnce: () -> Void = {
                bgLock.lock()
                let id = bgTask
                bgTask = .invalid
                bgLock.unlock()
                if id != .invalid {
                    UIApplication.shared.endBackgroundTask(id)
                }
            }

            bgLock.lock()
            bgTask = UIApplication.shared.beginBackgroundTask(withName: "ZeroTrackBgFlush") {
                #if os(iOS) && canImport(BackgroundTasks)
                if #available(iOS 13.0, *) {
                    self.scheduleBackgroundDrainIfNeeded()
                }
                #endif
                endBgOnce()
            }
            bgLock.unlock()

            self.stateLock.lock()
            self.currentLife = .background
            self.stateLock.unlock()
            self.bgFlushQueue.async {
                self.pushEnv()
                self.flush()
            }

            self.bgFlushQueue.asyncAfter(deadline: .now() + 8.0) {
                #if os(iOS) && canImport(BackgroundTasks)
                if #available(iOS 13.0, *) {
                    self.scheduleBackgroundDrainIfNeeded()
                }
                #endif
                endBgOnce()
            }
        }

        NotificationCenter.default.addObserver(
            forName: UIApplication.willTerminateNotification,
            object: nil,
            queue: nil
        ) { [weak self] _ in
            guard let self = self else { return }
            self.stateLock.lock()
            self.currentLife = .terminating
            self.stateLock.unlock()
            self.flush()
        }
        #endif
    }

    private func startDriverThread(client c: ZeroTrackClient, clientGen: UInt64) {
        let t = Thread { [weak self] in
            guard let self = self else { return }
            while true {
                self.stateLock.lock()
                let isRunning = self.running
                self.stateLock.unlock()
                if !isRunning { break }

                autoreleasepool {
                    self.wakeCond.lock()
                    let observedGen = self.lastWakeGen
                    self.wakeCond.unlock()

                    guard let dir = try? c.nextDirective() else {
                        Thread.sleep(forTimeInterval: 0.5)
                        return
                    }

                    switch dir {
                    case .idle:
                        self.wakeThrottleLock.lock()
                        self.driverInIdle = true
                        self.wakeThrottleLock.unlock()
                        defer {
                            self.wakeThrottleLock.lock()
                            self.driverInIdle = false
                            self.wakeThrottleLock.unlock()
                        }
                        // Barrier check (P1-6): use `hasDispatchableWork()` instead of `pendingBytes()`
                        // so policy-paused BestEffort data never causes an Idle busy-spin!
                        if !c.hasDispatchableWork() {
                            self.wakeCond.lock()
                            if self.lastWakeGen == observedGen {
                                self.wakeCond.wait()
                            }
                            self.wakeCond.unlock()
                        }

                    case .wait(let delayMs, _):
                        let secs = Double(max(delayMs, 5)) / 1000.0
                        self.wakeCond.lock()
                        if self.lastWakeGen == observedGen {
                            self.wakeCond.wait(until: Date(timeIntervalSinceNow: secs))
                        }
                        self.wakeCond.unlock()

                    case .refreshAuth:
                        self.stateLock.lock()
                        let provider = self.currentConfig?.authTokenProvider
                        self.stateLock.unlock()
                        if let token = provider?() {
                            c.setAuthToken(token: token)
                            c.reportAuthRefreshed(ok: true)
                        } else {
                            c.reportAuthRefreshed(ok: false)
                        }
                        self.signalWake()

                    case .sendBatch(let batch):
                        self.stateLock.lock()
                        let offline = self.simulatedOffline
                        let replayN = self.debugReplayEveryN
                        self.stateLock.unlock()
                        if offline {
                            // Never leak the lease on simulatedOffline! Return immediately so Rust Core NACKs.
                            _ = try? c.reportOutcome(
                                leaseGen: batch.leaseGen,
                                outcome: .retryableError(
                                    httpStatus: nil,
                                    errorCode: "SIMULATED_OFFLINE",
                                    retryAfterMs: nil,
                                    latencyMs: 1
                                )
                            )
                            self.signalWake()
                            return
                        }

                        self.statsLock.lock()
                        if !self.lastDispatchedEndpoint.isEmpty && self.lastDispatchedEndpoint != batch.endpointUrl {
                            self.statFailovers += 1
                        }
                        self.lastDispatchedEndpoint = batch.endpointUrl
                        self.dispatchCounter += 1
                        let n = self.dispatchCounter
                        self.statsLock.unlock()

                        let shouldReplay = replayN > 0 && (n % replayN == 0)
                        // Non-blocking async dispatch! Coordinator immediately loops to fill 1..4 window!
                        self.dispatchNativeHttpAsync(
                            client: c,
                            clientGen: clientGen,
                            batch: batch,
                            replayOnceBeforeFinal: shouldReplay
                        )
                    }
                }
            }
        }
        t.name = "zerotrack-ios-driver"
        t.qualityOfService = .utility
        t.start()
    }

    private func dispatchNativeHttpAsync(
        client c: ZeroTrackClient,
        clientGen: UInt64,
        batch: FfiUploadBatch,
        replayOnceBeforeFinal: Bool
    ) {
        let key = ActiveTaskKey(clientGen: clientGen, leaseGen: batch.leaseGen)
        let startNs = DispatchTime.now().uptimeNanoseconds

        let finishOnce: (FfiUploadOutcome) -> Void = { [weak self] outcome in
            guard let self = self else { return }
            self.tasksLock.lock()
            let removed = self.activeTasks.removeValue(forKey: key) != nil
            self.tasksLock.unlock()
            // Single idempotent completion gate (even if cancel + completion race)
            guard removed else { return }

            self.statsLock.lock()
            if case .committed(_, _, _, let latencyMs) = outcome {
                self.statBatchesOk += 1
                self.statWireBytes += Int64(batch.body.count)
                self.statLastRttMs = Int64(latencyMs)
            } else {
                self.statBatchesErr += 1
            }
            self.statsLock.unlock()

            _ = try? c.reportOutcome(leaseGen: batch.leaseGen, outcome: outcome)
            self.signalWake()
        }

        guard let url = URL(string: batch.endpointUrl) else {
            _ = try? c.reportOutcome(
                leaseGen: batch.leaseGen,
                outcome: .retryableError(httpStatus: nil, errorCode: "BAD_URL", retryAfterMs: nil, latencyMs: 1)
            )
            signalWake()
            return
        }

        var req = URLRequest(url: url)
        req.httpMethod = "POST"
        req.httpBody = batch.body
        req.timeoutInterval = max(5.0, Double(batch.timeoutMs) / 1000.0)
        req.setValue("application/vnd.zerotrack.envelope+octet-stream", forHTTPHeaderField: "Content-Type")
        req.setValue("keep-alive", forHTTPHeaderField: "Connection")

        let sendAttempt: (@escaping (FfiUploadOutcome) -> Void) -> URLSessionDataTask = { [weak self] cb in
            let reqStartNs = DispatchTime.now().uptimeNanoseconds
            return self!.urlSession.dataTask(with: req) { [weak self] data, response, error in
                guard let self = self else { return }
                let elapsedMs = max(1, UInt32((DispatchTime.now().uptimeNanoseconds - reqStartNs) / 1_000_000))
                let outcome = self.parseHttpOutcome(
                    batch: batch,
                    data: data,
                    response: response as? HTTPURLResponse,
                    error: error,
                    elapsedMs: elapsedMs
                )
                cb(outcome)
            }
        }

        let task: URLSessionDataTask
        if replayOnceBeforeFinal {
            task = sendAttempt { [weak self] firstOutcome in
                guard let self = self else { return }
                if case .committed = firstOutcome {
                    self.statsLock.lock()
                    self.statDupReplays += 1
                    self.statsLock.unlock()
                }
                let secondTask = sendAttempt { finalOutcome in
                    finishOnce(finalOutcome)
                }
                self.tasksLock.lock()
                let stillActive = self.activeTasks[key] != nil
                if stillActive {
                    self.activeTasks[key] = secondTask
                }
                self.tasksLock.unlock()
                if stillActive {
                    secondTask.resume()
                } else {
                    secondTask.cancel()
                }
            }
        } else {
            let _ = startNs
            task = sendAttempt { outcome in
                finishOnce(outcome)
            }
        }

        // Register BEFORE `resume()` so fast completions or concurrent cancels always find the key!
        tasksLock.lock()
        activeTasks[key] = task
        tasksLock.unlock()
        task.resume()
    }

    private func parseHttpOutcome(
        batch: FfiUploadBatch,
        data: Data?,
        response: HTTPURLResponse?,
        error: Error?,
        elapsedMs: UInt32
    ) -> FfiUploadOutcome {
        if let err = error as NSError? {
            if err.domain == NSURLErrorDomain && err.code == NSURLErrorCancelled {
                // Cancelled locally (e.g. background expiration) -> do not report as 5xx outage
                return .retryableError(httpStatus: 499, errorCode: "CLIENT_CANCELLED", retryAfterMs: nil, latencyMs: elapsedMs)
            }
            return .retryableError(httpStatus: nil, errorCode: nil, retryAfterMs: nil, latencyMs: elapsedMs)
        }
        guard let httpResp = response else {
            return .retryableError(httpStatus: nil, errorCode: nil, retryAfterMs: nil, latencyMs: elapsedMs)
        }

        let code = httpResp.statusCode
        let body = data ?? Data()

        switch code {
        case 200:
            if let obj = (try? JSONSerialization.jsonObject(with: body)) as? [String: Any],
               let ackHex = obj["acked_batch_digest"] as? String,
               let digest = hexToData(ackHex),
               digest.count == 32 {
                let serverTs = obj["server_ts"] as? Int64
                var signedRaw: Data? = nil
                if let sc = obj["signed_config"], JSONSerialization.isValidJSONObject(sc) {
                    signedRaw = try? JSONSerialization.data(withJSONObject: sc)
                }
                return .committed(
                    ackedBatchDigest: digest,
                    serverTimeMs: serverTs,
                    signedConfigRaw: signedRaw,
                    latencyMs: elapsedMs
                )
            }
            return .retryableError(httpStatus: 200, errorCode: "MISSING_ACK_DIGEST", retryAfterMs: nil, latencyMs: elapsedMs)

        case 413:
            return .payloadTooLarge(failedBodyLen: UInt64(batch.body.count))

        case 401, 403:
            return .authOrKeyExpired(errorCode: extractErrCode(body))

        case 400, 422:
            let errCode = extractErrCode(body)
            if errCode == "SCHEMA_INVALID" {
                return .schemaInvalid(httpStatus: UInt16(code), badSegmentIds: [])
            }
            return .retryableError(httpStatus: UInt16(code), errorCode: errCode, retryAfterMs: nil, latencyMs: elapsedMs)

        case 429, 503:
            let raMs = parseRetryAfterMs(httpResp.value(forHTTPHeaderField: "Retry-After"))
            let errCode = (code == 429) ? "RATE_LIMITED" : extractErrCode(body)
            return .retryableError(httpStatus: UInt16(code), errorCode: errCode, retryAfterMs: raMs, latencyMs: elapsedMs)

        default:
            return .retryableError(httpStatus: UInt16(code), errorCode: nil, retryAfterMs: nil, latencyMs: elapsedMs)
        }
    }

    private func parseRetryAfterMs(_ header: String?) -> UInt64? {
        guard let raw = header?.trimmingCharacters(in: .whitespacesAndNewlines), !raw.isEmpty else {
            return nil
        }
        if let secs = UInt64(raw) {
            return secs.multipliedReportingOverflow(by: 1000).partialValue
        }
        let fmt = DateFormatter()
        fmt.locale = Locale(identifier: "en_US_POSIX")
        fmt.timeZone = TimeZone(abbreviation: "GMT")
        for pattern in [
            "EEE, dd MMM yyyy HH:mm:ss zzz",
            "EEEE, dd-MMM-yy HH:mm:ss zzz",
            "EEE MMM d HH:mm:ss yyyy"
        ] {
            fmt.dateFormat = pattern
            if let dt = fmt.date(from: raw) {
                let delta = dt.timeIntervalSinceNow
                if delta > 0 {
                    return UInt64(min(delta, 600.0) * 1000.0)
                }
                return 1000
            }
        }
        return nil
    }

    private func extractErrCode(_ body: Data) -> String? {
        guard let obj = (try? JSONSerialization.jsonObject(with: body)) as? [String: Any],
              let code = obj["code"] as? String, !code.isEmpty else {
            return nil
        }
        return code
    }

    private func hexToData(_ hex: String) -> Data? {
        let chars = Array(hex.utf8)
        guard chars.count % 2 == 0 else { return nil }
        var out = Data(capacity: chars.count / 2)
        var i = 0
        while i < chars.count {
            guard let hi = hexVal(chars[i]), let lo = hexVal(chars[i + 1]) else { return nil }
            out.append((hi << 4) | lo)
            i += 2
        }
        return out
    }

    private func hexVal(_ b: UInt8) -> UInt8? {
        switch b {
        case 48...57: return b - 48
        case 65...70: return b - 55
        case 97...102: return b - 87
        default: return nil
        }
    }
}
