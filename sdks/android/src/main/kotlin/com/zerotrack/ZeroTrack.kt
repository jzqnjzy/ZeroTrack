package com.zerotrack

import android.app.Application
import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.os.Build
import android.os.PowerManager
import androidx.lifecycle.DefaultLifecycleObserver
import androidx.lifecycle.LifecycleOwner
import androidx.lifecycle.ProcessLifecycleOwner
import androidx.work.Constraints
import androidx.work.ExistingWorkPolicy
import androidx.work.NetworkType as WorkNetworkType
import androidx.work.OneTimeWorkRequestBuilder
import androidx.work.WorkManager
import androidx.work.Worker
import androidx.work.WorkerParameters
import org.json.JSONObject
import uniffi.zerotrack_uniffi.*
import java.io.File
import java.net.HttpURLConnection
import java.net.URL
import java.nio.charset.StandardCharsets
import java.text.SimpleDateFormat
import java.util.Locale
import java.util.TimeZone
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ThreadFactory
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

internal object ZeroTrackJni {
    @Volatile
    var loaded: Boolean = false
        private set

    init {
        loaded = try {
            System.loadLibrary("zerotrack_uniffi")
            true
        } catch (_: Throwable) {
            false
        }
    }

    @JvmStatic
    external fun nativeTrack(
        handleId: Long,
        tableUtf8: ByteArray,
        payload: ByteArray,
        priority: Int,
    ): Long

    @JvmStatic
    external fun nativeTrackString(
        handleId: Long,
        tableUtf8: ByteArray,
        payload: String,
        priority: Int,
    ): Long

    @JvmStatic
    external fun nativeAcquireRealtimePtr(handleId: Long): Long

    @JvmStatic
    external fun nativeCloseRealtimeAdmission(rtPtr: Long)

    @JvmStatic
    external fun nativeReleaseRealtimePtr(rtPtr: Long)

    @JvmStatic
    external fun nativeTrackRealtimeId(
        rtPtr: Long,
        tableId: Int,
        payload: ByteArray,
        timestampMs: Long,
        laneHint: Int,
    ): Int

    @JvmStatic
    external fun nativeTrackRealtimeIdString(
        rtPtr: Long,
        tableId: Int,
        payload: String,
        timestampMs: Long,
        laneHint: Int,
    ): Int
}

internal fun mapRealtimePushCode(code: Int): FfiRealtimePushStatus = when (code) {
    0 -> FfiRealtimePushStatus.ENQUEUED
    1 -> FfiRealtimePushStatus.DROPPED_RING_FULL
    2 -> FfiRealtimePushStatus.DROPPED_OVERSIZE
    3 -> FfiRealtimePushStatus.DROPPED_CONTENDED
    4 -> FfiRealtimePushStatus.DROPPED_CONSENT_DISABLED
    5 -> FfiRealtimePushStatus.DROPPED_INVALID_ARG
    6 -> FfiRealtimePushStatus.CLOSED
    else -> FfiRealtimePushStatus.NOT_ENABLED
}

data class ZeroTrackRealtimeConfig(
    val enabled: Boolean = true,
    val ringSlots: Int = 1024,
    val maxPayloadBytes: Int = 4096,
    val laneCount: Int = 1,
    val prefaultPages: Boolean = true,
    val maxCasRetries: Int = 8,
    val drainBatchSize: Int = 128,
    val drainActiveIntervalMs: Int = 10,
    val drainIdleIntervalMs: Int = 50,
    val maxEventsPerSec: Int = 2000,
    val maxBytesPerSec: Int = 1024 * 1024,
    val dropSummaryIntervalMs: Int = 10_000,
) {
    internal fun toFfi(): FfiRealtimeConfig = FfiRealtimeConfig(
        enabled = enabled,
        ringSlots = ringSlots.coerceAtLeast(0).toUInt(),
        maxPayloadBytes = maxPayloadBytes.coerceAtLeast(0).toUInt(),
        laneCount = laneCount.coerceIn(1, 4).toUByte(),
        prefaultPages = prefaultPages,
        maxCasRetries = maxCasRetries.coerceIn(1, 32).toUByte(),
        drainBatchSize = drainBatchSize.coerceAtLeast(1).toUInt(),
        drainActiveIntervalMs = drainActiveIntervalMs.coerceAtLeast(1).toUInt(),
        drainIdleIntervalMs = drainIdleIntervalMs.coerceAtLeast(1).toUInt(),
        maxEventsPerSec = maxEventsPerSec.coerceAtLeast(0).toUInt(),
        maxBytesPerSec = maxBytesPerSec.coerceAtLeast(0).toUInt(),
        dropSummaryIntervalMs = dropSummaryIntervalMs.coerceAtLeast(0).toUInt(),
    )
}

/**
 * Decoupled, AutoCloseable Tier-1 wait-free realtime producer handle.
 * Android NDK / C++ RTC engines can pass `nativeHandlePtr()` directly to `zt_uniffi_track_realtime_id_c`.
 */
class ZeroTrackRealtimeHandle internal constructor(rawPtr: Long) : AutoCloseable {
    private val ptr = AtomicLong(rawPtr)

    fun nativeHandlePtr(): Long = ptr.get()

    fun closeAdmission() {
        val p = ptr.get()
        if (p != 0L && ZeroTrackJni.loaded) {
            ZeroTrackJni.nativeCloseRealtimeAdmission(p)
        }
    }

    fun track(
        tableId: UInt,
        payload: ByteArray,
        timestampMs: Long = System.currentTimeMillis(),
        laneHint: Int = 0,
    ): FfiRealtimePushStatus {
        val p = ptr.get()
        if (p == 0L) return FfiRealtimePushStatus.CLOSED
        if (!ZeroTrackJni.loaded) return FfiRealtimePushStatus.NOT_ENABLED
        return mapRealtimePushCode(
            ZeroTrackJni.nativeTrackRealtimeId(p, tableId.toInt(), payload, timestampMs, laneHint)
        )
    }

    /** Zero-JVM-ByteArray overload: passes Java `String` directly to JNI `GetStringRegion`. */
    fun track(
        tableId: UInt,
        jsonPayload: String,
        timestampMs: Long = System.currentTimeMillis(),
        laneHint: Int = 0,
    ): FfiRealtimePushStatus {
        val p = ptr.get()
        if (p == 0L) return FfiRealtimePushStatus.CLOSED
        if (!ZeroTrackJni.loaded) return FfiRealtimePushStatus.NOT_ENABLED
        return mapRealtimePushCode(
            ZeroTrackJni.nativeTrackRealtimeIdString(p, tableId.toInt(), jsonPayload, timestampMs, laneHint)
        )
    }

    override fun close() {
        val p = ptr.getAndSet(0L)
        if (p != 0L && ZeroTrackJni.loaded) {
            ZeroTrackJni.nativeReleaseRealtimePtr(p)
        }
    }
}

data class ZeroTrackStats(
    val batchesOk: Long,
    val batchesErr: Long,
    val wireBytes: Long,
    val failovers: Long,
    val dupReplays: Long,
    val lastRttMs: Long,
    val activeEndpoint: String,
)

data class ZeroTrackConfig(
    val endpoint: String,
    /**
     * Optional backup ingest endpoints for automatic multi-domain failover
     * on DNS/TCP/timeout/5xx outages (automatically probes primary after 10 minutes).
     */
    val fallbackEndpoints: List<String> = emptyList(),
    val appId: String,
    val keyId: UShort = 1u,
    val deviceKey: ByteArray,
    val configVerifyPubKey: ByteArray? = null,
    /**
     * Per-process storage isolation tag. Leave null (recommended) to auto-detect from
     * the current Android process name (`"main"` for main process, `"push"` for `:push`, etc.).
     */
    val processTag: String? = null,
    /**
     * Local encrypted storage quota threshold in bytes (clamped to 2 MiB..100 MiB, default 20 MiB).
     */
    val maxDiskBytes: Long = 20L * 1024L * 1024L,
    /**
     * Maximum concurrent in-flight upload window under Wi-Fi/Ethernet (clamped 1..4, default 3).
     */
    val maxUploadConcurrency: Int = 3,
    val enableWorkManagerFallback: Boolean = true,
    val authTokenProvider: (() -> ByteArray?)? = null,
    /**
     * Optional wait-free realtime channel configuration (`null` = disabled, zero extra RAM / threads).
     */
    val realtime: ZeroTrackRealtimeConfig? = null,
)

/**
 * ZeroTrack Android official thin shell.
 * Single Coordinator driver thread + bounded 4-thread self-reclaiming HTTP pool (`allowCoreThreadTimeOut`).
 */
object ZeroTrack {
    @Volatile
    private var client: ZeroTrackClient? = null
    @Volatile
    private var fastHandleId: Long = 0L
    private val tableBytesCache = ConcurrentHashMap<String, ByteArray>()
    private val lastWakeSignalMs = AtomicLong(0L)
    @Volatile
    private var appContext: Context? = null
    @Volatile
    private var currentConfig: ZeroTrackConfig? = null
    @Volatile
    private var running = false
    @Volatile
    private var resolvedProcessTag: String = "main"

    private val wakeLock = ReentrantLock()
    private val wakeCond = wakeLock.newCondition()
    @Volatile
    private var lastWakeGen: Long = 0
    private val driverInIdle = AtomicBoolean(false)

    @Volatile
    private var currentNet: FfiNetworkType = FfiNetworkType.WIFI
    @Volatile
    private var currentLife: FfiAppLifecycle = FfiAppLifecycle.FOREGROUND

    private val statBatchesOk = AtomicLong(0)
    private val statBatchesErr = AtomicLong(0)
    private val statWireBytes = AtomicLong(0)
    private val statFailovers = AtomicLong(0)
    private val statDupReplays = AtomicLong(0)
    private val statLastRttMs = AtomicLong(0)
    private val lastDispatchedEndpoint = AtomicReference("")
    private val simulatedOffline = AtomicBoolean(false)
    @Volatile
    private var debugReplayEveryN: Int = 0
    private val dispatchCounter = AtomicLong(0)

    private val httpThreadSeq = AtomicInteger(1)
    private val httpPool: ThreadPoolExecutor = ThreadPoolExecutor(
        4,
        4,
        30L,
        TimeUnit.SECONDS,
        LinkedBlockingQueue(8),
        ThreadFactory { r ->
            Thread(r, "zerotrack-http-${httpThreadSeq.getAndIncrement()}").apply {
                isDaemon = true
            }
        }
    ).apply {
        allowCoreThreadTimeOut(true)
    }

    fun init(application: Application, config: ZeroTrackConfig) {
        if (client != null) return
        synchronized(this) {
            if (client != null) return
            appContext = application.applicationContext
            currentConfig = config
            val tag = resolveProcessTag(application, config.processTag)
            resolvedProcessTag = tag
            val rootDir = File(application.filesDir, "zerotrack").absolutePath
            val ffiCfg = FfiConfig(
                rootDir = rootDir,
                processTag = tag,
                appId = config.appId,
                endpointUrl = config.endpoint,
                fallbackEndpoints = config.fallbackEndpoints,
                keyId = config.keyId,
                deviceKey = config.deviceKey,
                configVerifyPubKey = config.configVerifyPubKey,
                maxDiskBytes = config.maxDiskBytes.coerceAtLeast(0L).toULong(),
            )
            val rt = config.realtime
            val c = if (rt != null && rt.enabled) {
                ZeroTrackClient.openWithRealtime(ffiCfg, rt.toFfi())
            } else {
                ZeroTrackClient.open(ffiCfg)
            }
            c.setMaxUploadConcurrency(config.maxUploadConcurrency.coerceIn(1, 4).toUByte())
            c.setWakeCallback(object : FfiWakeCallback {
                override fun onWake() {
                    signalWake()
                }
            })
            client = c
            fastHandleId = c.fastTrackHandleId().toLong()
            running = true
            registerSystemObservers(application)
            startDriverThread(c)
        }
    }

    internal fun resolveProcessTag(application: Application, explicitTag: String?): String {
        val raw = if (!explicitTag.isNullOrBlank()) {
            explicitTag.trim()
        } else {
            val procName = currentProcessName()
            val pkg = application.packageName
            when {
                procName.isNullOrBlank() || procName == pkg -> "main"
                procName.startsWith("$pkg:") -> procName.substring(pkg.length + 1)
                else -> procName
            }
        }
        return sanitizeProcessTag(raw)
    }

    private fun currentProcessName(): String? {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.P) {
            val name = Application.getProcessName()
            if (!name.isNullOrBlank()) return name
        }
        return try {
            File("/proc/self/cmdline").readBytes()
                .takeWhile { it != 0.toByte() }
                .toByteArray()
                .toString(StandardCharsets.UTF_8)
                .trim()
                .ifEmpty { null }
        } catch (_: Throwable) {
            null
        }
    }

    internal fun sanitizeProcessTag(raw: String): String {
        val sb = StringBuilder(raw.length.coerceAtMost(64))
        for (ch in raw) {
            if (sb.length >= 64) break
            if (ch in 'a'..'z' || ch in 'A'..'Z' || ch in '0'..'9' || ch == '-' || ch == '_') {
                sb.append(ch)
            } else {
                sb.append('_')
            }
        }
        return sb.toString().trim('_').ifEmpty { "main" }
    }

    fun setUserId(userId: String) {
        client?.setUserId(userId)
    }

    fun setEndpoints(primary: String, fallbacks: List<String> = emptyList()) {
        client?.setEndpoints(primary, fallbacks)
        signalWake()
    }

    fun setMaxUploadConcurrency(maxConcurrency: Int) {
        client?.setMaxUploadConcurrency(maxConcurrency.coerceIn(1, 4).toUByte())
        signalWake()
    }

    fun activeEndpoint(): String? = client?.activeEndpoint()

    fun stats(): ZeroTrackStats = ZeroTrackStats(
        batchesOk = statBatchesOk.get(),
        batchesErr = statBatchesErr.get(),
        wireBytes = statWireBytes.get(),
        failovers = statFailovers.get(),
        dupReplays = statDupReplays.get(),
        lastRttMs = statLastRttMs.get(),
        activeEndpoint = client?.activeEndpoint() ?: "",
    )

    fun setSimulatedOffline(offline: Boolean) {
        simulatedOffline.set(offline)
        val net = if (offline) FfiNetworkType.OFFLINE else currentNet
        client?.updateEnv(FfiEnvState(net, currentLife, false))
        signalWake()
    }

    fun setDebugReplayEveryN(everyN: Int) {
        debugReplayEveryN = everyN.coerceAtLeast(0)
    }

    fun setSimulatedLowPower(lowPower: Boolean, slowCellular: Boolean = false) {
        val net = if (simulatedOffline.get()) {
            FfiNetworkType.OFFLINE
        } else if (slowCellular) {
            FfiNetworkType.CELLULAR_SLOW
        } else {
            currentNet
        }
        client?.updateEnv(FfiEnvState(net, currentLife, lowPower))
        signalWake()
    }

    fun setConsent(enabled: Boolean) {
        client?.setConsent(enabled)
        signalWake()
    }

    fun registerRealtimeTable(tableName: String): UInt {
        val c = client ?: throw IllegalStateException("ZeroTrack not initialized")
        return c.registerRealtimeTable(tableName)
    }

    fun acquireRealtimeHandle(): ZeroTrackRealtimeHandle? {
        val hid = fastHandleId
        if (hid <= 0L || !ZeroTrackJni.loaded) return null
        val ptr = ZeroTrackJni.nativeAcquireRealtimePtr(hid)
        return if (ptr != 0L) ZeroTrackRealtimeHandle(ptr) else null
    }

    fun trackRealtime(
        table: String,
        payload: ByteArray,
        timestampMs: Long = System.currentTimeMillis(),
        laneHint: Int = 0,
    ): FfiRealtimePushStatus {
        val c = client ?: return FfiRealtimePushStatus.NOT_ENABLED
        return c.trackRealtime(table, payload, timestampMs, laneHint.coerceAtLeast(0).toUInt())
    }

    fun trackRealtimeId(
        tableId: UInt,
        payload: ByteArray,
        timestampMs: Long = System.currentTimeMillis(),
        laneHint: Int = 0,
    ): FfiRealtimePushStatus {
        val c = client ?: return FfiRealtimePushStatus.NOT_ENABLED
        return c.trackRealtimeId(tableId, payload, timestampMs, laneHint.coerceAtLeast(0).toUInt())
    }

    fun realtimeStats(): FfiRealtimeStats {
        return client?.realtimeStats() ?: FfiRealtimeStats(
            enqueued = 0UL,
            drainedCommitted = 0UL,
            droppedRingFull = 0UL,
            droppedOversize = 0UL,
            droppedContended = 0UL,
            droppedConsentDisabled = 0UL,
            droppedClosed = 0UL,
            droppedInvalidArg = 0UL,
            droppedRateLimited = 0UL,
            droppedFiltered = 0UL,
            droppedStoreErr = 0UL,
            ringCapacity = 0u,
            highWatermark = 0u,
        )
    }

    /** Zero-JVM-ByteArray fast path: passes `jsonPayload` String directly to JNI without `toByteArray()`. */
    fun track(table: String, jsonPayload: String, priority: FfiPriority = FfiPriority.NORMAL): Long {
        val hid = fastHandleId
        val seq = if (hid > 0L && ZeroTrackJni.loaded) {
            val tBytes = tableBytesCache.computeIfAbsent(table) { it.toByteArray(StandardCharsets.UTF_8) }
            val pInt = when (priority) {
                FfiPriority.CRITICAL -> 0
                FfiPriority.URGENT -> 1
                FfiPriority.NORMAL -> 2
            }
            ZeroTrackJni.nativeTrackString(hid, tBytes, jsonPayload, pInt)
        } else {
            val c = client ?: return -1L
            try {
                c.track(table, jsonPayload.toByteArray(StandardCharsets.UTF_8), priority).toLong()
            } catch (_: Throwable) {
                -1L
            }
        }
        if (seq > 0L) {
            maybeWakeCoordinator(priority)
        }
        return seq
    }

    fun track(table: String, payload: ByteArray, priority: FfiPriority = FfiPriority.NORMAL): Long {
        val hid = fastHandleId
        val seq = if (hid > 0L && ZeroTrackJni.loaded) {
            val tBytes = tableBytesCache.computeIfAbsent(table) { it.toByteArray(StandardCharsets.UTF_8) }
            val pInt = when (priority) {
                FfiPriority.CRITICAL -> 0
                FfiPriority.URGENT -> 1
                FfiPriority.NORMAL -> 2
            }
            ZeroTrackJni.nativeTrack(hid, tBytes, payload, pInt)
        } else {
            val c = client ?: return -1L
            try {
                c.track(table, payload, priority).toLong()
            } catch (_: Throwable) {
                -1L
            }
        }
        if (seq > 0L) {
            maybeWakeCoordinator(priority)
        }
        return seq
    }

    private fun maybeWakeCoordinator(priority: FfiPriority) {
        // Lost-wakeup fix: bypass 200ms throttle ONLY when Priority is CRITICAL or
        // the Coordinator is truly asleep in Idle (never during Wait(delayMs), which
        // would otherwise create a 400-1600 Hz JNI wake storm when upload slots are full).
        if (priority == FfiPriority.CRITICAL || driverInIdle.get()) {
            signalWake()
        } else {
            val now = System.currentTimeMillis()
            val prev = lastWakeSignalMs.get()
            if (now - prev >= 200L && lastWakeSignalMs.compareAndSet(prev, now)) {
                signalWake()
            }
        }
    }

    fun flush() {
        client?.flush()
        signalWake()
    }

    fun purgeAll(resetInstallId: Boolean = false) {
        client?.purgeAll(resetInstallId)
        signalWake()
    }

    /**
     * Single-Coordinator timed drain for WorkManager: does NOT spawn a second `nextDirective()`
     * caller; instead wakes the single Coordinator and waits until pending bytes & in-flight
     * count drain to zero, `isStopped()` flips, or `maxWaitMs` elapses.
     */
    internal fun waitForCoordinatorDrain(maxWaitMs: Long, isStopped: () -> Boolean): Boolean {
        val c = client ?: return false
        c.flush()
        signalWake()
        val deadline = System.currentTimeMillis() + maxWaitMs
        while (System.currentTimeMillis() < deadline && !isStopped()) {
            if (c.corePendingBytes() == 0UL && c.inFlightCount() == 0u) {
                return true
            }
            try {
                Thread.sleep(150L)
            } catch (_: InterruptedException) {
                return false
            }
        }
        return c.corePendingBytes() == 0UL && c.inFlightCount() == 0u
    }

    private fun signalWake() {
        wakeLock.withLock {
            lastWakeGen++
            wakeCond.signalAll()
        }
    }

    private fun startDriverThread(c: ZeroTrackClient) {
        Thread({
            while (running) {
                try {
                    val observedGen = lastWakeGen
                    when (val dir = c.nextDirective()) {
                        is FfiUploadDirective.Idle -> {
                            driverInIdle.set(true)
                            try {
                                // Barrier check (P1-6): use `hasDispatchableWork()` instead of `pendingBytes()`
                                // so policy-paused BestEffort data never causes an Idle busy-spin!
                                if (!c.hasDispatchableWork()) {
                                    wakeLock.withLock {
                                        if (lastWakeGen == observedGen && running) {
                                            wakeCond.await()
                                        }
                                    }
                                }
                            } finally {
                                driverInIdle.set(false)
                            }
                        }
                        is FfiUploadDirective.Wait -> {
                            wakeLock.withLock {
                                if (lastWakeGen == observedGen && running) {
                                    wakeCond.awaitNanos(dir.delayMs.toLong().coerceAtLeast(5L) * 1_000_000L)
                                }
                            }
                        }
                        is FfiUploadDirective.RefreshAuth -> {
                            val token = currentConfig?.authTokenProvider?.invoke()
                            if (token != null) {
                                c.setAuthToken(token)
                                c.reportAuthRefreshed(true)
                            } else {
                                c.reportAuthRefreshed(false)
                            }
                            signalWake()
                        }
                        is FfiUploadDirective.SendBatch -> {
                            val batch = dir.batch
                            if (simulatedOffline.get()) {
                                c.reportOutcome(
                                    batch.leaseGen,
                                    FfiUploadOutcome.RetryableError(null, "SIMULATED_OFFLINE", null, 1u),
                                )
                                signalWake()
                                continue
                            }
                            val prevEp = lastDispatchedEndpoint.getAndSet(batch.endpointUrl)
                            if (prevEp.isNotEmpty() && prevEp != batch.endpointUrl) {
                                statFailovers.incrementAndGet()
                            }

                            val n = dispatchCounter.incrementAndGet()
                            val replay = debugReplayEveryN > 0 && (n % debugReplayEveryN == 0L)

                            try {
                                httpPool.execute {
                                    try {
                                        if (replay) {
                                            val dupRes = executeNativeHttp(batch)
                                            if (dupRes is FfiUploadOutcome.Committed) {
                                                statDupReplays.incrementAndGet()
                                            }
                                        }
                                        val outcome = executeNativeHttp(batch)
                                        if (outcome is FfiUploadOutcome.Committed) {
                                            statBatchesOk.incrementAndGet()
                                            statWireBytes.addAndGet(batch.body.size.toLong())
                                            statLastRttMs.set(outcome.latencyMs.toLong())
                                        } else {
                                            statBatchesErr.incrementAndGet()
                                        }
                                        c.reportOutcome(batch.leaseGen, outcome)
                                    } catch (_: Throwable) {
                                        statBatchesErr.incrementAndGet()
                                        try {
                                            c.reportOutcome(
                                                batch.leaseGen,
                                                FfiUploadOutcome.RetryableError(null, "WORKER_ERR", null, 1u),
                                            )
                                        } catch (_: Throwable) {
                                        }
                                    } finally {
                                        signalWake()
                                    }
                                }
                            } catch (_: RejectedExecutionException) {
                                // Pool saturated -> immediately release lease so it never hangs!
                                c.reportOutcome(
                                    batch.leaseGen,
                                    FfiUploadOutcome.RetryableError(null, "POOL_REJECTED", null, 1u),
                                )
                                signalWake()
                            }
                        }
                    }
                } catch (_: Throwable) {
                    Thread.sleep(1_000)
                }
            }
        }, "zerotrack-driver").apply {
            isDaemon = true
            start()
        }
    }

    private fun executeNativeHttp(batch: FfiUploadBatch): FfiUploadOutcome {
        val startMs = System.currentTimeMillis()
        var conn: HttpURLConnection? = null
        var shouldDisconnect = true
        return try {
            val timeoutMs = batch.timeoutMs.toInt().coerceIn(5_000, 30_000)
            conn = (URL(batch.endpointUrl).openConnection() as HttpURLConnection).apply {
                requestMethod = "POST"
                doOutput = true
                instanceFollowRedirects = false
                connectTimeout = timeoutMs.coerceAtMost(10_000)
                readTimeout = timeoutMs
                setRequestProperty("Content-Type", "application/vnd.zerotrack.envelope+octet-stream")
                setRequestProperty("Connection", "Keep-Alive")
                setFixedLengthStreamingMode(batch.body.size)
            }
            conn.outputStream.use { it.write(batch.body) }
            val code = conn.responseCode
            val latency = (System.currentTimeMillis() - startMs).coerceAtLeast(1).toUInt()
            val stream = if (code in 200..299) conn.inputStream else conn.errorStream
            val bodyText = stream?.bufferedReader(StandardCharsets.UTF_8)?.use { it.readText() } ?: ""
            // Only preserve socket in Android's Keep-Alive pool after cleanly draining response body!
            shouldDisconnect = code !in 200..299

            when (code) {
                200 -> {
                    val json = JSONObject(bodyText)
                    val ackHex = json.optString("acked_batch_digest", "")
                    val digest = hexToBytes(ackHex)
                    if (digest != null && digest.size == 32) {
                        val signedRaw = json.optJSONObject("signed_config")
                            ?.toString()?.toByteArray(StandardCharsets.UTF_8)
                        FfiUploadOutcome.Committed(
                            ackedBatchDigest = digest,
                            serverTimeMs = if (json.has("server_ts")) json.optLong("server_ts") else null,
                            signedConfigRaw = signedRaw,
                            latencyMs = latency,
                        )
                    } else {
                        FfiUploadOutcome.RetryableError(200u, "MISSING_ACK_DIGEST", null, latency)
                    }
                }
                413 -> FfiUploadOutcome.PayloadTooLarge(batch.body.size.toULong())
                401, 403 -> FfiUploadOutcome.AuthOrKeyExpired(extractErrCode(bodyText))
                400, 422 -> {
                    val errCode = extractErrCode(bodyText)
                    if (errCode == "SCHEMA_INVALID") {
                        FfiUploadOutcome.SchemaInvalid(code.toUShort(), emptyList())
                    } else {
                        FfiUploadOutcome.RetryableError(code.toUShort(), errCode, null, latency)
                    }
                }
                429, 503 -> {
                    val raMs = parseRetryAfterMs(conn.getHeaderField("Retry-After"))
                    val errCode = if (code == 429) "RATE_LIMITED" else extractErrCode(bodyText)
                    FfiUploadOutcome.RetryableError(code.toUShort(), errCode, raMs, latency)
                }
                else -> FfiUploadOutcome.RetryableError(code.toUShort(), null, null, latency)
            }
        } catch (_: Throwable) {
            val latency = (System.currentTimeMillis() - startMs).coerceAtLeast(1).toUInt()
            FfiUploadOutcome.RetryableError(null, null, null, latency)
        } finally {
            if (shouldDisconnect) {
                conn?.disconnect()
            }
        }
    }

    private fun parseRetryAfterMs(raw: String?): ULong? {
        val trimmed = raw?.trim() ?: return null
        if (trimmed.isEmpty()) return null
        trimmed.toLongOrNull()?.let { secs ->
            if (secs <= 0L) return 1000UL
            return (secs.coerceAtMost(600L) * 1000L).toULong()
        }
        val patterns = arrayOf(
            "EEE, dd MMM yyyy HH:mm:ss zzz",
            "EEEE, dd-MMM-yy HH:mm:ss zzz",
            "EEE MMM d HH:mm:ss yyyy",
        )
        for (p in patterns) {
            try {
                val fmt = SimpleDateFormat(p, Locale.US).apply {
                    timeZone = TimeZone.getTimeZone("GMT")
                }
                val dt = fmt.parse(trimmed) ?: continue
                val delta = dt.time - System.currentTimeMillis()
                return if (delta > 0L) delta.coerceAtMost(600_000L).toULong() else 1000UL
            } catch (_: Throwable) {
            }
        }
        return null
    }

    private fun extractErrCode(body: String): String? {
        return try {
            JSONObject(body).optString("code", "").ifEmpty { null }
        } catch (_: Throwable) {
            null
        }
    }

    private fun hexToBytes(hex: String): ByteArray? {
        if (hex.length % 2 != 0) return null
        return try {
            ByteArray(hex.length / 2) { i ->
                hex.substring(i * 2, i * 2 + 2).toInt(16).toByte()
            }
        } catch (_: Throwable) {
            null
        }
    }

    private fun pushEnv(context: Context) {
        val pm = context.getSystemService(Context.POWER_SERVICE) as? PowerManager
        val lowPower = pm?.isPowerSaveMode == true
        // Preserve simulatedOffline even when system network callbacks fire!
        val net = if (simulatedOffline.get()) FfiNetworkType.OFFLINE else currentNet
        client?.updateEnv(FfiEnvState(net, currentLife, lowPower))
        signalWake()
    }

    private fun registerSystemObservers(application: Application) {
        val cm = application.getSystemService(Context.CONNECTIVITY_SERVICE) as? ConnectivityManager
        cm?.registerDefaultNetworkCallback(object : ConnectivityManager.NetworkCallback() {
            override fun onAvailable(network: Network) {
                val caps = cm.getNetworkCapabilities(network)
                currentNet = when {
                    caps == null -> FfiNetworkType.OFFLINE
                    caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI) -> FfiNetworkType.WIFI
                    caps.hasTransport(NetworkCapabilities.TRANSPORT_ETHERNET) -> FfiNetworkType.ETHERNET
                    caps.hasTransport(NetworkCapabilities.TRANSPORT_CELLULAR) -> FfiNetworkType.CELLULAR_FAST
                    else -> FfiNetworkType.CELLULAR_SLOW
                }
                pushEnv(application)
            }

            override fun onLost(network: Network) {
                currentNet = FfiNetworkType.OFFLINE
                pushEnv(application)
            }
        })

        ProcessLifecycleOwner.get().lifecycle.addObserver(object : DefaultLifecycleObserver {
            override fun onStart(owner: LifecycleOwner) {
                currentLife = FfiAppLifecycle.FOREGROUND
                pushEnv(application)
            }

            override fun onStop(owner: LifecycleOwner) {
                currentLife = FfiAppLifecycle.BACKGROUND
                pushEnv(application)
                client?.flush()
                if (currentConfig?.enableWorkManagerFallback == true) {
                    scheduleWorkManagerFallback(application)
                }
            }
        })
    }

    private fun scheduleWorkManagerFallback(context: Context) {
        val req = OneTimeWorkRequestBuilder<ZeroTrackUploadWorker>()
            .setConstraints(
                Constraints.Builder().setRequiredNetworkType(WorkNetworkType.CONNECTED).build()
            )
            .build()
        WorkManager.getInstance(context)
            .enqueueUniqueWork("zerotrack_bg_flush_$resolvedProcessTag", ExistingWorkPolicy.KEEP, req)
    }
}

class ZeroTrackUploadWorker(
    context: Context,
    params: WorkerParameters,
) : Worker(context, params) {
    override fun doWork(): Result {
        val drained = ZeroTrack.waitForCoordinatorDrain(maxWaitMs = 25_000L) { isStopped }
        return if (drained || isStopped) Result.success() else Result.retry()
    }
}
