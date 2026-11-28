import SwiftUI
import UIKit

@main
struct ZeroTrackSoakApp: App {
    @StateObject private var engine = SoakEngine.shared
    @Environment(\.scenePhase) private var scenePhase

    init() {
        SoakEngine.shared.startFromLaunchArguments()
    }

    var body: some Scene {
        WindowGroup {
            SoakHudView(snap: engine.snapshot)
                .preferredColorScheme(.dark)
                .onAppear {
                    applyKeepAwake()
                }
                .onChange(of: scenePhase) { phase in
                    if phase == .active {
                        applyKeepAwake()
                    }
                }
        }
    }

    private func applyKeepAwake() {
        DispatchQueue.main.async {
            UIApplication.shared.isIdleTimerDisabled = true
            UIScreen.main.brightness = 0.08
        }
    }
}

struct SoakHudView: View {
    let snap: LiveSnapshot

    var body: some View {
        ScrollView {
            VStack(alignment: .leading, spacing: 10) {
                HStack {
                    Text("ZeroTrack iOS 24h Soak")
                        .font(.system(size: 20, weight: .bold, design: .monospaced))
                        .foregroundColor(.green)
                    Spacer()
                    Text(snap.offlineSimulated ? "OFFLINE" : snap.mode.uppercased())
                        .font(.system(size: 13, weight: .bold, design: .monospaced))
                        .padding(.horizontal, 8)
                        .padding(.vertical, 4)
                        .background(snap.offlineSimulated ? Color.orange : Color.blue.opacity(0.6))
                        .cornerRadius(6)
                }

                Text("iPhone 13 Pro Max (A15) | PID \(snap.pid)")
                    .font(.system(size: 12, design: .monospaced))
                    .foregroundColor(.gray)
                Text("User: \(snap.userId)")
                    .font(.system(size: 11, design: .monospaced))
                    .foregroundColor(.secondary)

                Divider()

                metricRow("Rate (EPS)", "\(String(format: "%.1f", snap.actualRateEps)) / \(snap.targetRateEps)")
                metricRow("Tracked / MaxSeq", "\(snap.trackedOk) / \(snap.maxSeq)")
                metricRow("Batches OK / ERR", "\(snap.batchesOk) / \(snap.batchesErr)")
                metricRow("Dup Replays / Failovers", "\(snap.dupReplays) / \(snap.failovers)")
                metricRow("Wire / Raw (MiB)", "\(fmtMb(snap.wireBytes)) / \(fmtMb(snap.rawBytes))")
                metricRow("Last RTT", "\(snap.lastRttMs) ms")
                metricRow("Active EP", snap.activeEndpoint.replacingOccurrences(of: "http://", with: ""))

                Divider()

                metricRow("JNI/FFI p50 / p95", "\(snap.p50Us) us / \(snap.p95Us) us")
                metricRow("p99 / >16.6ms", "\(snap.p99Us) us / \(snap.over16Ms)")
                metricRow("CPU (1-core %)", "\(snap.cpu1CorePct)%")
                metricRow("Memory (Phys / RSS)", "\(snap.physFootprintMb) / \(snap.rssMb) MiB")
                metricRow("Local Disk Dir", "\(snap.dirKb) KiB")
                metricRow("Battery / Thermal", "\(snap.batteryPct)% / \(snap.thermalState)")
            }
            .padding(16)
        }
        .background(Color.black.ignoresSafeArea())
    }

    private func metricRow(_ label: String, _ value: String) -> some View {
        HStack {
            Text(label)
                .font(.system(size: 13, design: .monospaced))
                .foregroundColor(.gray)
            Spacer()
            Text(value)
                .font(.system(size: 13, weight: .semibold, design: .monospaced))
                .foregroundColor(.white)
                .lineLimit(1)
        }
    }

    private func fmtMb(_ bytes: Int64) -> String {
        String(format: "%.2f", Double(bytes) / 1_048_576.0)
    }
}
