package com.zerotrack.soak

import android.app.Application
import com.zerotrack.ZeroTrack
import com.zerotrack.ZeroTrackConfig
import com.zerotrack.ZeroTrackRealtimeConfig

class ZeroTrackSoakApp : Application() {
    override fun onCreate() {
        super.onCreate()
        ZeroTrack.init(
            this,
            ZeroTrackConfig(
                endpoint = DEFAULT_US2_ENDPOINT,
                fallbackEndpoints = listOf(DEFAULT_JP_ENDPOINT),
                appId = DEFAULT_APP_ID,
                keyId = 1u,
                deviceKey = ByteArray(32) { 0x42.toByte() },
                processTag = null, // auto-detected from process name!
                enableWorkManagerFallback = true,
                realtime = ZeroTrackRealtimeConfig(
                    enabled = true,
                    ringSlots = 1024,
                    maxPayloadBytes = 4096,
                    laneCount = 1,
                    prefaultPages = true,
                ),
            ),
        )
        ZeroTrack.setDebugReplayEveryN(25)
    }

    companion object {
        const val DEFAULT_APP_ID = "zerotrack-ha"
        const val DEFAULT_JP_ENDPOINT = "http://127.0.0.1:18900/v1/ingest"
        const val DEFAULT_US2_ENDPOINT = "http://127.0.0.1:18901/v1/ingest"
    }
}
