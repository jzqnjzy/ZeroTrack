package com.zerotrack.soak

import android.app.Activity
import android.content.Intent
import android.graphics.Color
import android.graphics.Typeface
import android.graphics.drawable.GradientDrawable
import android.os.Build
import android.os.Bundle
import android.os.Handler
import android.os.Looper
import android.os.Process
import android.view.Gravity
import android.view.WindowManager
import android.widget.Button
import android.widget.LinearLayout
import android.widget.ScrollView
import android.widget.TextView
import com.zerotrack.ZeroTrack
import java.util.Locale

class MainActivity : Activity() {
    private val handler = Handler(Looper.getMainLooper())
    private lateinit var tvStatusBadge: TextView
    private lateinit var tvEndpoint: TextView
    private lateinit var tvEvents: TextView
    private lateinit var tvUpload: TextView
    private lateinit var tvLatency: TextView
    private lateinit var tvDevice: TextView
    private lateinit var tvFooter: TextView

    private val refreshTick = object : Runnable {
        override fun run() {
            render(SoakEngine.snapshot())
            handler.postDelayed(this, 1000L)
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        window.addFlags(WindowManager.LayoutParams.FLAG_KEEP_SCREEN_ON)
        // Dim backlight during 24h continuous soak to avoid display-induced battery heating
        window.attributes = window.attributes.apply { screenBrightness = 0.08f }
        buildUi()
        handleIntent(intent)
    }

    override fun onNewIntent(intent: Intent?) {
        super.onNewIntent(intent)
        if (intent != null) handleIntent(intent)
    }

    private fun handleIntent(intent: Intent) {
        val runId = intent.getStringExtra("run_id") ?: SoakEngine.currentRunId
        val userId = intent.getStringExtra("user_id") ?: SoakEngine.currentUserId
        val mode = intent.getStringExtra("mode") ?: SoakEngine.currentMode
        val rate = intent.getIntExtra("rate", SoakEngine.targetBaseRate.get())
        val primary = intent.getStringExtra("primary")
        val fallback = intent.getStringExtra("fallback")

        val svcIntent = Intent(this, SoakForegroundService::class.java).apply {
            putExtra("run_id", runId)
            putExtra("user_id", userId)
            putExtra("mode", mode)
            putExtra("rate", rate)
            if (primary != null) putExtra("primary", primary)
            if (fallback != null) putExtra("fallback", fallback)
        }
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            startForegroundService(svcIntent)
        } else {
            startService(svcIntent)
        }
    }

    override fun onResume() {
        super.onResume()
        handler.removeCallbacks(refreshTick)
        handler.post(refreshTick)
    }

    override fun onPause() {
        super.onPause()
        handler.removeCallbacks(refreshTick)
    }

    private fun buildUi() {
        val scroll = ScrollView(this).apply {
            setBackgroundColor(Color.parseColor("#0D1117"))
        }
        val root = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(44, 68, 44, 48)
        }

        val title = TextView(this).apply {
            text = "ZeroTrack 24h Soak HUD"
            setTextColor(Color.parseColor("#F0F6FC"))
            textSize = 24f
            typeface = Typeface.DEFAULT_BOLD
        }
        root.addView(title)

        tvStatusBadge = TextView(this).apply {
            text = "INITIALIZING..."
            setTextColor(Color.parseColor("#0D1117"))
            textSize = 14f
            typeface = Typeface.DEFAULT_BOLD
            setPadding(24, 10, 24, 10)
            background = pillBg("#3FB950")
            layoutParams = LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.WRAP_CONTENT,
                LinearLayout.LayoutParams.WRAP_CONTENT,
            ).apply { topMargin = 18; bottomMargin = 24 }
        }
        root.addView(tvStatusBadge)

        tvEndpoint = addCard(root, "ACTIVE HA ENDPOINT (JP ↔ US2)")
        tvEvents = addCard(root, "WRITE THROUGHPUT & VOLUME")
        tvUpload = addCard(root, "UPLOAD, COMPRESSION & FAILOVER")
        tvLatency = addCard(root, "SDK track() LATENCY & JANK")
        tvDevice = addCard(root, "ANDROID DEVICE RESOURCES (KIRIN 980)")

        val btnRow1 = LinearLayout(this).apply {
            orientation = LinearLayout.HORIZONTAL
            layoutParams = LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT,
                LinearLayout.LayoutParams.WRAP_CONTENT,
            ).apply { topMargin = 20 }
        }
        btnRow1.addView(makeBtn("Normal", "#238636") {
            if (!SoakEngine.currentUserId.startsWith("aws_")) SoakEngine.setMode("normal")
        })
        btnRow1.addView(makeBtn("Burst 4x", "#D29922") {
            if (!SoakEngine.currentUserId.startsWith("aws_")) SoakEngine.setMode("burst")
        })
        btnRow1.addView(makeBtn("Offline", "#8957E5") {
            if (!SoakEngine.currentUserId.startsWith("aws_")) SoakEngine.toggleOffline()
        })
        root.addView(btnRow1)

        val btnRow2 = LinearLayout(this).apply {
            orientation = LinearLayout.HORIZONTAL
            layoutParams = LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT,
                LinearLayout.LayoutParams.WRAP_CONTENT,
            ).apply { topMargin = 14 }
        }
        btnRow2.addView(makeBtn("Flush Now", "#1F6FEB") { ZeroTrack.flush() })
        btnRow2.addView(makeBtn("SIGKILL Self", "#DA3633") {
            if (!SoakEngine.currentUserId.startsWith("aws_")) Process.killProcess(Process.myPid())
        })
        root.addView(btnRow2)

        tvFooter = TextView(this).apply {
            setTextColor(Color.parseColor("#8B949E"))
            textSize = 12f
            setPadding(0, 24, 0, 0)
        }
        root.addView(tvFooter)

        scroll.addView(root)
        setContentView(scroll)
    }

    private fun addCard(parent: LinearLayout, header: String): TextView {
        val box = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(32, 24, 32, 24)
            background = GradientDrawable().apply {
                setColor(Color.parseColor("#161B22"))
                cornerRadius = 24f
                setStroke(2, Color.parseColor("#30363D"))
            }
            layoutParams = LinearLayout.LayoutParams(
                LinearLayout.LayoutParams.MATCH_PARENT,
                LinearLayout.LayoutParams.WRAP_CONTENT,
            ).apply { bottomMargin = 18 }
        }
        val lbl = TextView(this).apply {
            text = header
            setTextColor(Color.parseColor("#58A6FF"))
            textSize = 12f
            typeface = Typeface.DEFAULT_BOLD
        }
        val body = TextView(this).apply {
            text = "--"
            setTextColor(Color.parseColor("#E6EDF3"))
            textSize = 15f
            typeface = Typeface.MONOSPACE
            setPadding(0, 8, 0, 0)
        }
        box.addView(lbl)
        box.addView(body)
        parent.addView(box)
        return body
    }

    private fun makeBtn(label: String, hexColor: String, onClick: () -> Unit): Button {
        return Button(this).apply {
            text = label
            setTextColor(Color.WHITE)
            textSize = 13f
            isAllCaps = false
            background = pillBg(hexColor)
            gravity = Gravity.CENTER
            layoutParams = LinearLayout.LayoutParams(0, 112, 1f).apply {
                marginEnd = 12
            }
            setOnClickListener { onClick() }
        }
    }

    private fun pillBg(hex: String): GradientDrawable = GradientDrawable().apply {
        setColor(Color.parseColor(hex))
        cornerRadius = 18f
    }

    private fun render(s: LiveSnapshot) {
        val (badgeText, badgeColor) = when {
            s.offlineSimulated -> "OFFLINE ACCUMULATE" to "#8957E5"
            s.mode == "burst" -> "BURST 4x (${s.targetRateEps} eps)" to "#D29922"
            s.mode == "drain_only" -> "DRAINING TO IDLE" to "#1F6FEB"
            else -> "RUNNING • ${s.mode.uppercase(Locale.US)}" to "#3FB950"
        }
        tvStatusBadge.text = badgeText
        tvStatusBadge.background = pillBg(badgeColor)

        val epLabel = when {
            s.activeEndpoint == ZeroTrackSoakApp.DEFAULT_JP_ENDPOINT -> "PRIMARY  ${s.activeEndpoint}"
            s.activeEndpoint == ZeroTrackSoakApp.DEFAULT_US2_ENDPOINT -> "FALLBACK ${s.activeEndpoint}"
            else -> s.activeEndpoint.ifEmpty { "(none)" }
        }
        tvEndpoint.text = "$epLabel\nLast RTT: ${s.lastRttMs} ms  |  Failovers: ${s.failovers}"

        val rawMb = s.rawBytes / (1024.0 * 1024.0)
        tvEvents.text = String.format(
            Locale.US,
            "Tracked : %,d  (max_seq=%,d)\nRate    : %.0f / %d eps  |  Raw: %.2f MiB",
            s.trackedOk,
            s.maxSeq,
            s.actualRateEps,
            s.targetRateEps,
            rawMb,
        )

        val wireMb = s.wireBytes / (1024.0 * 1024.0)
        val ratio = if (wireMb > 0.01) rawMb / wireMb else 0.0
        tvUpload.text = String.format(
            Locale.US,
            "Batches : %,d ok / %d err  |  DupReplays: %d\nWire    : %.2f MiB  (Compression: %.2fx)",
            s.batchesOk,
            s.batchesErr,
            s.dupReplays,
            wireMb,
            ratio,
        )

        tvLatency.text = String.format(
            Locale.US,
            "p50: %.1f µs   p95: %.1f µs   p99: %.1f µs\n>16.6ms (1 frame): %d calls",
            s.p50Us,
            s.p95Us,
            s.p99Us,
            s.over16Ms,
        )

        tvDevice.text = String.format(
            Locale.US,
            "CPU : %.1f%% (1 core) / %.2f%% (8 cores)\nMEM : PSS %.2f MiB  |  RSS %.2f MiB\nDISK: %d KiB  |  BAT: %d%% @ %.1f°C",
            s.cpu1CorePct,
            s.cpu1CorePct / 8.0,
            s.pssMb,
            s.rssMb,
            s.dirKb,
            s.batteryPct,
            s.batteryTempC,
        )

        tvFooter.text = "PID=${s.pid}  |  User=${s.userId}  |  JNI=libzerotrack_uniffi.so (16KiB)"
    }
}
