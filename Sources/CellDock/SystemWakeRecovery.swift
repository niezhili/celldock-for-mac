import AppKit
import Combine
import Foundation
import OSLog

private let wakeRecoveryLogger = Logger(
    subsystem: "app.celldock.mac",
    category: "WakeRecovery"
)

/// Sleep and display sleep leave the USB modem powered but with a dead ECM
/// bridge. The app has no wake listener, and the 5-second network poll only
/// publishes when a status field changed, so a wake that leaves the snapshot
/// identical never starts the existing recovery ladder. This coordinator turns
/// wake into an explicit event: force a refresh, reset the failure budget, drive
/// the existing ladder, then rebuild interface-pinned proxies.
@MainActor
final class SystemWakeRecoveryCoordinator {
    private weak var appState: AppState?
    private var observations: Set<AnyCancellable> = []
    private var debounceTask: Task<Void, Never>?
    private var pipelineTask: Task<Void, Never>?
    private var generation: UInt64 = 0

    init(appState: AppState) {
        self.appState = appState
    }

    func start() {
        guard observations.isEmpty else { return }
        let center = NSWorkspace.shared.notificationCenter
        center.publisher(for: NSWorkspace.didWakeNotification)
            .receive(on: DispatchQueue.main)
            .sink { [weak self] _ in
                Task { @MainActor in self?.handleWake(reason: "systemWake") }
            }
            .store(in: &observations)
        center.publisher(for: NSWorkspace.screensDidWakeNotification)
            .receive(on: DispatchQueue.main)
            .sink { [weak self] _ in
                Task { @MainActor in self?.handleWake(reason: "screenWake") }
            }
            .store(in: &observations)
    }

    func stop() {
        observations.removeAll()
        debounceTask?.cancel()
        debounceTask = nil
        pipelineTask?.cancel()
        pipelineTask = nil
        generation &+= 1
    }

    /// System wake and screen wake arrive back-to-back. Keep only one pipeline
    /// per burst; a newer wake invalidates any in-flight run.
    private func handleWake(reason: String) {
        debounceTask?.cancel()
        generation &+= 1
        let current = generation
        wakeRecoveryLogger.notice(
            "wake detected generation=\(current) reason=\(reason, privacy: .public)"
        )
        debounceTask = Task { @MainActor in
            try? await Task.sleep(nanoseconds: 1_500_000_000)
            guard !Task.isCancelled, self.generation == current else { return }
            self.runPipeline(generation: current)
        }
    }

    private func runPipeline(generation: UInt64) {
        guard let appState else { return }
        pipelineTask?.cancel()
        pipelineTask = Task { @MainActor in
            appState.beginWakeRecovery()
            appState.wakeRefresh()
            wakeRecoveryLogger.notice("forced refresh #1 generation=\(generation)")

            try? await Task.sleep(nanoseconds: 2_000_000_000)
            guard self.generation == generation else { return }
            appState.wakeRefresh()
            wakeRecoveryLogger.notice("forced refresh #2 generation=\(generation)")
            appState.wakeRecoverIfNeeded()

            // The soft ladder itself sleeps 3s + 1s + 8s + 1s before verifying,
            // so allow enough room for a full run before giving up.
            for _ in 0..<15 {
                try? await Task.sleep(nanoseconds: 2_000_000_000)
                guard self.generation == generation else { return }
                if appState.isCellularLinkActiveForWakeRecovery {
                    wakeRecoveryLogger.notice(
                        "link active generation=\(generation); rebuilding proxies"
                    )
                    appState.wakeRebuildProxies()
                    return
                }
            }
            wakeRecoveryLogger.error("wake recovery timed out generation=\(generation)")
        }
    }
}
