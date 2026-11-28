package com.zerotrack.soak

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.os.BatteryManager
import android.os.Build
import android.os.IBinder
import android.os.Process
import android.util.Log
import com.zerotrack.ZeroTrack
import com.zerotrack.ZeroTrackRealtimeHandle
import org.json.JSONObject
import uniffi.zerotrack_uniffi.FfiPriority
import java.io.File
import java.io.FileOutputStream
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.concurrent.thread

data class LiveSnapshot(
    val running: Boolean,
    val mode: String,
    val userId: String,
    val targetRateEps: Int,
    val actualRateEps: Double,
    val trackedOk: Long,
    val maxSeq: Long,
    val rawBytes: Long,
    val batchesOk: Long,
    val batchesErr: Long,
    val wireBytes: Long,
    val failovers: Long,
    val dupReplays: Long,
    val lastRttMs: Long,
    val activeEndpoint: String,
    val offlineSimulated: Boolean,
    val p50Us: Double,
    val p95Us: Double,
    val p99Us: Double,
    val over16Ms: Long,
    val cpu1CorePct: Double,
    val pssMb: Double,
    val rssMb: Double,
    val dirKb: Long,
    val batteryPct: Int,
    val batteryTempC: Double,
    val pid: Int,
)

object SoakEngine {
    private val running = AtomicBoolean(false)
    private val writersRunning = AtomicBoolean(false)
    private val offlineSim = AtomicBoolean(false)

    @Volatile var currentMode: String = "aws_smoke_5m"
    @Volatile var currentUserId: String = "aws_lg_stylo5_v142_5m"
    @Volatile var currentRunId: String = "aws_df_android_v142_5m"
    val targetBaseRate = AtomicInteger(300)

    private val trackedOk = AtomicLong(0)
    private val maxSeq = AtomicLong(0)
    private val rawBytes = AtomicLong(0)
    private val over16Ms = AtomicLong(0)

    // v1.4 Wait-Free Realtime RTC telemetry
    private val rtOver1Ms = AtomicLong(0)
    private val rtLatLock = Any()
    private val rtLatSamplesNs = LongArray(4096)
    private var rtLatCount = 0
    @Volatile private var rtHandle: ZeroTrackRealtimeHandle? = null
    @Volatile private var rtTableId: UInt = 0u
    private val rtOversizePayload = ByteArray(4097) { 0x5A }

    private val latLock = Any()
    private val latSamplesNs = LongArray(4096)
    private var latCount = 0

    @Volatile private var lastCpu1CorePct: Double = 0.0
    @Volatile private var lastActualEps: Double = 0.0
    @Volatile private var lastP50Us: Double = 0.0
    @Volatile private var lastP95Us: Double = 0.0
    @Volatile private var lastP99Us: Double = 0.0
    @Volatile private var lastPssKb: Long = 0
    @Volatile private var lastRssKb: Long = 0
    @Volatile private var lastDirBytes: Long = 0
    @Volatile private var lastBatPct: Int = -1
    @Volatile private var lastBatTempC: Double = 0.0

    private var appCtx: Context? = null
    private var metricsFile: File? = null

    private val smallPool: Array<ByteArray> = Array(64) { makePayload(it, 256) }
    private val medPool: Array<ByteArray> = Array(16) { makePayload(1000 + it, 4096) }
    private val bigPool: Array<ByteArray> = Array(4) { makePayload(9000 + it, 20480) }
    private val smallStrPool: Array<String> = Array(64) { makePayloadStr(it, 256) }
    private val medStrPool: Array<String> = Array(16) { makePayloadStr(1000 + it, 4096) }
    private val bigStrPool: Array<String> = Array(4) { makePayloadStr(9000 + it, 20480) }
    private val rtOversizeStr: String = "Z".repeat(4097)

    fun configureAndStart(
        context: Context,
        runId: String,
        userId: String,
        mode: String,
        baseRate: Int,
        primary: String?,
        fallback: String?,
    ) {
        val ctx = context.applicationContext
        appCtx = ctx
        currentRunId = runId
        currentUserId = userId
        currentMode = mode
        targetBaseRate.set(baseRate.coerceIn(10, 5000))

        ZeroTrack.setUserId(userId)
        if (!primary.isNullOrBlank()) {
            val fbs = if (!fallback.isNullOrBlank()) listOf(fallback) else emptyList()
            ZeroTrack.setEndpoints(primary, fbs)
        }

        val extDir = ctx.getExternalFilesDir(null) ?: ctx.filesDir
        extDir.mkdirs()
        metricsFile = File(extDir, "soak_metrics_${runId}.jsonl")

        if (mode == "drain_only") {
            writersRunning.set(false)
            offlineSim.set(false)
            ZeroTrack.setSimulatedOffline(false)
            ZeroTrack.setSimulatedLowPower(false, false)
            ZeroTrack.flush()
            appendJsonl(
                JSONObject().apply {
                    put("event", "drain_requested")
                    put("ts_ms", System.currentTimeMillis())
                    put("pid", Process.myPid())
                    put("user_id", userId)
                    put("active_ep", ZeroTrack.activeEndpoint() ?: "")
                }
            )
            if (running.compareAndSet(false, true)) {
                startChaosAndTelemetryLoop()
            }
            return
        }

        if (running.compareAndSet(false, true)) {
            try {
                rtTableId = ZeroTrack.registerRealtimeTable("android_rtc_qos")
                rtHandle = ZeroTrack.acquireRealtimeHandle()
            } catch (t: Throwable) {
                Log.w("ZT_SMOKE", "registerRealtimeTable failed: $t")
            }
            appendJsonl(
                JSONObject().apply {
                    put("event", "apk_boot_start")
                    put("ts_ms", System.currentTimeMillis())
                    put("pid", Process.myPid())
                    put("run_id", runId)
                    put("user_id", userId)
                    put("mode", mode)
                    put("device_model", "${Build.MANUFACTURER} ${Build.MODEL} Android ${Build.VERSION.RELEASE}")
                    put("active_ep", ZeroTrack.activeEndpoint() ?: "")
                }
            )
            startWriters(4)
            startRealtimeWriters(2)
            startChaosAndTelemetryLoop()
        } else {
            // Already running: switch mode/rate live without accidentally reviving writers during drain!
            if (mode != "aws_smoke_5m" && mode != "drain_only" && !writersRunning.get()) {
                startWriters(4)
            }
            if (mode != "offline_cycle" && mode != "offline_kill") {
                offlineSim.set(false)
                ZeroTrack.setSimulatedOffline(false)
            }
            if (mode != "bg_cycle") {
                ZeroTrack.setSimulatedLowPower(false, false)
            }
        }
    }

    fun setMode(mode: String) {
        currentMode = mode
        if (mode == "drain_only") {
            writersRunning.set(false)
            offlineSim.set(false)
            ZeroTrack.setSimulatedOffline(false)
            ZeroTrack.flush()
        } else {
            if (mode != "offline_cycle") {
                offlineSim.set(false)
                ZeroTrack.setSimulatedOffline(false)
            }
            if (mode != "bg_cycle") {
                ZeroTrack.setSimulatedLowPower(false, false)
            }
            if (!writersRunning.get() && running.get()) {
                startWriters(4)
            }
        }
    }

    fun toggleOffline(): Boolean {
        val next = !offlineSim.get()
        offlineSim.set(next)
        ZeroTrack.setSimulatedOffline(next)
        return next
    }

    fun snapshot(): LiveSnapshot {
        val st = ZeroTrack.stats()
        val effRate = if (currentMode == "burst") targetBaseRate.get() * 4
        else if (currentMode == "drain_only") 0
        else targetBaseRate.get()
        return LiveSnapshot(
            running = writersRunning.get(),
            mode = currentMode,
            userId = currentUserId,
            targetRateEps = effRate,
            actualRateEps = lastActualEps,
            trackedOk = trackedOk.get(),
            maxSeq = maxSeq.get(),
            rawBytes = rawBytes.get(),
            batchesOk = st.batchesOk,
            batchesErr = st.batchesErr,
            wireBytes = st.wireBytes,
            failovers = st.failovers,
            dupReplays = st.dupReplays,
            lastRttMs = st.lastRttMs,
            activeEndpoint = st.activeEndpoint,
            offlineSimulated = offlineSim.get(),
            p50Us = lastP50Us,
            p95Us = lastP95Us,
            p99Us = lastP99Us,
            over16Ms = over16Ms.get(),
            cpu1CorePct = lastCpu1CorePct,
            pssMb = lastPssKb / 1024.0,
            rssMb = lastRssKb / 1024.0,
            dirKb = lastDirBytes / 1024L,
            batteryPct = lastBatPct,
            batteryTempC = lastBatTempC,
            pid = Process.myPid(),
        )
    }

    private fun startWriters(threadCount: Int) {
        if (!writersRunning.compareAndSet(false, true)) return
        for (tid in 0 until threadCount) {
            thread(name = "zt-soak-writer-$tid", isDaemon = true) {
                var i = 0L
                var windowStartNs = System.nanoTime()
                var windowCount = 0L
                while (writersRunning.get()) {
                    val effRate = if (currentMode == "burst") targetBaseRate.get() * 4 else targetBaseRate.get()
                    val perThreadRate = (effRate.toDouble() / threadCount).coerceAtLeast(5.0)
                    val targetNs = ((windowCount.toDouble()) * 1_000_000_000.0 / perThreadRate).toLong()
                    val elapsedNs = System.nanoTime() - windowStartNs
                    if (elapsedNs > 5_000_000_000L) {
                        windowStartNs = System.nanoTime()
                        windowCount = 0
                    } else if (targetNs > elapsedNs + 1_000_000L) {
                        val sleepMs = ((targetNs - elapsedNs) / 1_000_000L).coerceAtMost(25L)
                        if (sleepMs > 0) Thread.sleep(sleepMs)
                    }

                    val idx = ((i + tid) and 0x7FFF).toInt()
                    val table: String
                    val prio: FfiPriority
                    val payloadStr: String
                    when {
                        i % 500L == 0L -> {
                            table = "crash_dump"
                            prio = FfiPriority.CRITICAL
                            payloadStr = bigStrPool[idx % bigStrPool.size]
                        }
                        i % 100L == 0L -> {
                            table = "pay_critical"
                            prio = FfiPriority.CRITICAL
                            payloadStr = smallStrPool[idx % smallStrPool.size]
                        }
                        i % 40L == 0L -> {
                            table = "perf_trace"
                            prio = FfiPriority.URGENT
                            payloadStr = medStrPool[idx % medStrPool.size]
                        }
                        i % 5L == 0L -> {
                            table = "im_msg"
                            prio = FfiPriority.URGENT
                            payloadStr = smallStrPool[idx % smallStrPool.size]
                        }
                        else -> {
                            table = "feed_view"
                            prio = FfiPriority.NORMAL
                            payloadStr = smallStrPool[idx % smallStrPool.size]
                        }
                    }

                    val t0 = System.nanoTime()
                    val seq = ZeroTrack.track(table, payloadStr, prio)
                    val dtNs = System.nanoTime() - t0

                    if (seq > 0) {
                        trackedOk.incrementAndGet()
                        rawBytes.addAndGet(payloadStr.length.toLong())
                        var curMax = maxSeq.get()
                        while (seq > curMax && !maxSeq.compareAndSet(curMax, seq)) {
                            curMax = maxSeq.get()
                        }
                        if (dtNs >= 16_600_000L) {
                            over16Ms.incrementAndGet()
                        }
                        if ((i and 7L) == 0L) {
                            synchronized(latLock) {
                                if (latCount < latSamplesNs.size) {
                                    latSamplesNs[latCount++] = dtNs
                                }
                            }
                        }
                    }
                    i++
                    windowCount++
                }
            }
        }
    }

    private fun startRealtimeWriters(rtThreads: Int) {
        val handle = rtHandle ?: return
        val tid = rtTableId
        for (idx in 0 until rtThreads) {
            thread(name = "zt-android-rt-rtc-$idx", isDaemon = true, priority = Thread.MAX_PRIORITY) {
                var cnt = 0L
                val perTick = (600 / rtThreads / 20).coerceAtLeast(1) // 600 eps total across 2 concurrent RT producers
                while (running.get()) {
                    if (!writersRunning.get()) {
                        Thread.sleep(200L)
                        continue
                    }
                    val tick0 = System.nanoTime()
                    val tsMs = System.currentTimeMillis()
                    for (k in 0 until perTick) {
                        cnt++
                        val payloadStr = if (cnt % 2000L == 0L) rtOversizeStr else smallStrPool[((cnt + idx) and 63L).toInt()]
                        val t0 = System.nanoTime()
                        handle.track(tid, payloadStr, tsMs, idx)
                        val dtNs = System.nanoTime() - t0
                        if (dtNs > 1_000_000L) {
                            rtOver1Ms.incrementAndGet()
                        }
                        if ((cnt and 3L) == 0L) {
                            synchronized(rtLatLock) {
                                if (rtLatCount < rtLatSamplesNs.size) {
                                    rtLatSamplesNs[rtLatCount++] = dtNs
                                }
                            }
                        }
                    }
                    val elMs = (System.nanoTime() - tick0) / 1_000_000L
                    if (elMs < 50L) Thread.sleep(50L - elMs)
                }
            }
        }
    }

    private fun startChaosAndTelemetryLoop() {
        thread(name = "zt-soak-monitor", isDaemon = true) {
            var prevTicks = readCpuTicks()
            var prevTimeMs = System.currentTimeMillis()
            var prevTracked = trackedOk.get()
            var prevWriteBytes = readBlockWriteBytes()
            var tick = 0L

            while (running.get()) {
                Thread.sleep(5_000)
                tick++

                // Environment chaos simulation inside app
                when (currentMode) {
                    "drain_only" -> {
                        if (tick % 2L == 0L) ZeroTrack.flush()
                    }
                    "burst_kill" -> {
                        targetBaseRate.set(800) // immediate 2x burst (800 Core + 600 RT = 1,400 eps)
                    }
                    "offline_kill" -> {
                        val elapsedSec = tick * 5L
                        val wantOff = elapsedSec in 15L..29L // 15s online -> 15s offline -> reconnect
                        if (offlineSim.getAndSet(wantOff) != wantOff) {
                            ZeroTrack.setSimulatedOffline(wantOff)
                            if (!wantOff) ZeroTrack.flush()
                        }
                    }
                    "aws_smoke_5m" -> {
                        val elapsedSec = tick * 5L
                        when {
                            elapsedSec in 60L..89L -> targetBaseRate.set(600) // 2x burst on low-end CPU
                            elapsedSec in 120L..134L -> {
                                targetBaseRate.set(300)
                                if (offlineSim.compareAndSet(false, true)) {
                                    ZeroTrack.setSimulatedOffline(true)
                                }
                            }
                            elapsedSec in 135L..179L -> {
                                if (offlineSim.compareAndSet(true, false)) {
                                    ZeroTrack.setSimulatedOffline(false)
                                }
                            }
                            elapsedSec >= 180L -> {
                                if (offlineSim.compareAndSet(true, false)) {
                                    ZeroTrack.setSimulatedOffline(false)
                                }
                                if (writersRunning.compareAndSet(true, false)) {
                                    ZeroTrack.flush()
                                } else if (elapsedSec % 10L == 0L) {
                                    ZeroTrack.flush()
                                }
                            }
                        }
                    }
                    "offline_cycle" -> {
                        val isOff = (tick % 5L) < 2L // 10s offline, 15s online
                        if (offlineSim.getAndSet(isOff) != isOff) {
                            ZeroTrack.setSimulatedOffline(isOff)
                        }
                    }
                    "bg_cycle" -> {
                        val lowPwr = (tick % 4L) < 2L
                        ZeroTrack.setSimulatedLowPower(lowPwr, slowCellular = lowPwr)
                        if (lowPwr) ZeroTrack.flush()
                    }
                }

                val nowMs = System.currentTimeMillis()
                val dtSec = ((nowMs - prevTimeMs).coerceAtLeast(100)) / 1000.0
                val curTicks = readCpuTicks()
                val curTracked = trackedOk.get()
                val curWriteBytes = readBlockWriteBytes()

                lastCpu1CorePct = (((curTicks - prevTicks).coerceAtLeast(0) / 100.0) / dtSec) * 100.0
                lastActualEps = (curTracked - prevTracked).coerceAtLeast(0) / dtSec
                val deltaWrite = (curWriteBytes - prevWriteBytes).coerceAtLeast(0)

                prevTicks = curTicks
                prevTimeMs = nowMs
                prevTracked = curTracked
                prevWriteBytes = curWriteBytes

                val (pss, rss) = readMemKb()
                lastPssKb = pss
                lastRssKb = rss
                appCtx?.let { ctx ->
                    lastDirBytes = dirSize(File(ctx.filesDir, "zerotrack"))
                    val (pct, temp) = readBattery(ctx)
                    lastBatPct = pct
                    lastBatTempC = temp
                }

                val sampleCopy: LongArray
                synchronized(latLock) {
                    sampleCopy = latSamplesNs.copyOf(latCount)
                    latCount = 0
                }
                if (sampleCopy.isNotEmpty()) {
                    sampleCopy.sort()
                    lastP50Us = pctUs(sampleCopy, 50.0)
                    lastP95Us = pctUs(sampleCopy, 95.0)
                    lastP99Us = pctUs(sampleCopy, 99.0)
                }

                val rtSampleCopy: LongArray
                synchronized(rtLatLock) {
                    rtSampleCopy = rtLatSamplesNs.copyOf(rtLatCount)
                    rtLatCount = 0
                }
                var rtP50 = 0.0
                var rtP99 = 0.0
                var rtMax = 0.0
                if (rtSampleCopy.isNotEmpty()) {
                    rtSampleCopy.sort()
                    rtP50 = pctUs(rtSampleCopy, 50.0)
                    rtP99 = pctUs(rtSampleCopy, 99.0)
                    rtMax = pctUs(rtSampleCopy, 100.0)
                }

                val st = ZeroTrack.stats()
                val rtSt = ZeroTrack.realtimeStats()
                appendJsonl(
                    JSONObject().apply {
                        put("event", "heartbeat")
                        put("ts_ms", nowMs)
                        put("pid", Process.myPid())
                        put("mode", currentMode)
                        put("writers_active", writersRunning.get())
                        put("user_id", currentUserId)
                        put("tracked_ok", curTracked)
                        put("max_seq", maxSeq.get())
                        put("actual_eps", (lastActualEps * 10.0).toLong() / 10.0)
                        put("raw_bytes", rawBytes.get())
                        put("batches_ok", st.batchesOk)
                        put("batches_err", st.batchesErr)
                        put("dup_replays", st.dupReplays)
                        put("wire_bytes", st.wireBytes)
                        put("failovers", st.failovers)
                        put("active_ep", st.activeEndpoint)
                        put("last_rtt_ms", st.lastRttMs)
                        put("cpu_1core_pct", (lastCpu1CorePct * 10.0).toLong() / 10.0)
                        put("pss_kb", pss)
                        put("rss_kb", rss)
                        put("delta_block_write", deltaWrite)
                        put("dir_bytes", lastDirBytes)
                        put("p50_us", (lastP50Us * 10.0).toLong() / 10.0)
                        put("p95_us", (lastP95Us * 10.0).toLong() / 10.0)
                        put("p99_us", (lastP99Us * 10.0).toLong() / 10.0)
                        put("over_16ms", over16Ms.get())
                        put("rt_enqueued", rtSt.enqueued.toLong())
                        put("rt_drained", rtSt.drainedCommitted.toLong())
                        put("rt_dropped", (rtSt.droppedRingFull + rtSt.droppedOversize + rtSt.droppedContended + rtSt.droppedRateLimited).toLong())
                        put("rt_p50_us", (rtP50 * 100.0).toLong() / 100.0)
                        put("rt_p99_us", (rtP99 * 100.0).toLong() / 100.0)
                        put("rt_max_us", (rtMax * 100.0).toLong() / 100.0)
                        put("rt_over_1ms", rtOver1Ms.get())
                        put("bat_pct", lastBatPct)
                        put("bat_temp_c", lastBatTempC)
                    }
                )
            }
        }
    }

    private fun appendJsonl(obj: JSONObject) {
        val line = obj.toString()
        Log.i("ZT_SMOKE", line)
        val f = metricsFile ?: return
        try {
            FileOutputStream(f, true).use { fos ->
                fos.write((line + "\n").toByteArray(StandardCharsets.UTF_8))
            }
        } catch (_: Throwable) {
        }
    }

    private fun makePayloadStr(seed: Int, targetLen: Int): String {
        val tag = if (seed % 16 == 0) "中文🚀" else "live_soak"
        val prefix = "{\"app\":\"zt_android_apk\",\"k\":$seed,\"scene\":\"$tag\",\"v\":\""
        val sb = StringBuilder(targetLen + 8).append(prefix)
        val dict = "abcdefghijklmnopqrstuvwxyz0123456789_-:,./"
        var x = seed.toLong() * 6364136223846793005L + 1L
        while (sb.length + 2 < targetLen) {
            x = x * 6364136223846793005L + 1442695040888963407L
            if ((x and 7L) == 0L && sb.length + 14 < targetLen) {
                sb.append("apk_evt_log_")
            } else {
                val idx = ((x ushr 32).toInt() and 0x7FFFFFFF) % dict.length
                sb.append(dict[idx])
            }
        }
        sb.append("\"}")
        return sb.toString()
    }

    private fun makePayload(seed: Int, targetLen: Int): ByteArray =
        makePayloadStr(seed, targetLen).toByteArray(StandardCharsets.UTF_8)

    private fun pctUs(sorted: LongArray, pct: Double): Double {
        if (sorted.isEmpty()) return 0.0
        val idx = (((sorted.size - 1) * pct) / 100.0).toInt().coerceIn(0, sorted.size - 1)
        return sorted[idx] / 1000.0
    }

    private fun readCpuTicks(): Long {
        return try {
            val s = File("/proc/self/stat").readText()
            val rp = s.lastIndexOf(')')
            if (rp <= 0) return 0L
            val parts = s.substring(rp + 1).trim().split(Regex("\\s+"))
            (parts.getOrNull(11)?.toLongOrNull() ?: 0L) + (parts.getOrNull(12)?.toLongOrNull() ?: 0L)
        } catch (_: Throwable) {
            0L
        }
    }

    private fun readMemKb(): Pair<Long, Long> {
        var pss = 0L
        var rss = 0L
        try {
            val rollup = File("/proc/self/smaps_rollup")
            if (rollup.exists()) {
                rollup.forEachLine { line ->
                    when {
                        line.startsWith("Pss:") -> pss = line.substring(4).trim().split(" ")[0].toLongOrNull() ?: pss
                        line.startsWith("Rss:") -> rss = line.substring(4).trim().split(" ")[0].toLongOrNull() ?: rss
                    }
                }
            }
        } catch (_: Throwable) {}
        if (pss == 0L) {
            try {
                val mi = android.os.Debug.MemoryInfo()
                android.os.Debug.getMemoryInfo(mi)
                pss = mi.totalPss.toLong()
            } catch (_: Throwable) {}
        }
        if (rss == 0L) {
            try {
                File("/proc/self/status").forEachLine { line ->
                    if (line.startsWith("VmRSS:")) {
                        rss = line.substring(6).trim().split(Regex("\\s+"))[0].toLongOrNull() ?: rss
                    }
                }
            } catch (_: Throwable) {}
        }
        return pss to rss
    }

    private fun readBlockWriteBytes(): Long {
        return try {
            var wb = 0L
            File("/proc/self/io").forEachLine { line ->
                if (line.startsWith("write_bytes:")) {
                    wb = line.substring(12).trim().toLongOrNull() ?: wb
                }
            }
            wb
        } catch (_: Throwable) {
            0L
        }
    }

    private fun dirSize(f: File): Long {
        if (!f.exists()) return 0L
        if (f.isFile) return f.length()
        return f.listFiles()?.sumOf { dirSize(it) } ?: 0L
    }

    fun stop() {
        running.set(false)
        writersRunning.set(false)
    }

    private fun readBattery(ctx: Context): Pair<Int, Double> {
        return try {
            val i = ctx.registerReceiver(null, IntentFilter(Intent.ACTION_BATTERY_CHANGED))
            val lvl = i?.getIntExtra(BatteryManager.EXTRA_LEVEL, -1) ?: -1
            val temp = (i?.getIntExtra(BatteryManager.EXTRA_TEMPERATURE, 0) ?: 0) / 10.0
            lvl to temp
        } catch (_: Throwable) {
            -1 to 0.0
        }
    }
}

class SoakForegroundService : Service() {
    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        if (intent == null) {
            stopSelf()
            return START_NOT_STICKY
        }
        startForegroundCompat()
        val runId = intent.getStringExtra("run_id") ?: SoakEngine.currentRunId
        val userId = intent.getStringExtra("user_id") ?: SoakEngine.currentUserId
        val mode = intent.getStringExtra("mode") ?: SoakEngine.currentMode
        val rate = intent.getIntExtra("rate", SoakEngine.targetBaseRate.get())
        val primary = intent.getStringExtra("primary")
        val fallback = intent.getStringExtra("fallback")
        SoakEngine.configureAndStart(this, runId, userId, mode, rate, primary, fallback)
        return START_NOT_STICKY
    }

    override fun onTaskRemoved(rootIntent: Intent?) {
        SoakEngine.stop()
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.N) {
            stopForeground(STOP_FOREGROUND_REMOVE)
        } else {
            @Suppress("DEPRECATION")
            stopForeground(true)
        }
        stopSelf()
        super.onTaskRemoved(rootIntent)
    }

    override fun onDestroy() {
        SoakEngine.stop()
        super.onDestroy()
    }

    override fun onBind(intent: Intent?): IBinder? = null

    private fun startForegroundCompat() {
        val channelId = "zerotrack_soak"
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            val nm = getSystemService(NotificationManager::class.java)
            nm?.createNotificationChannel(
                NotificationChannel(channelId, "ZeroTrack 24h Soak", NotificationManager.IMPORTANCE_LOW)
            )
            val n = Notification.Builder(this, channelId)
                .setContentTitle("ZeroTrack 24h Soak Active")
                .setContentText("Running high-intensity tracking + HA ClickHouse upload")
                .setSmallIcon(android.R.drawable.stat_sys_upload)
                .build()
            startForeground(1001, n)
        }
    }
}
