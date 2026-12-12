/// # RayBanManager
/// Streams camera frames from Meta glasses through the Wearables Device Access Toolkit
/// (DAT SDK 1.x): registration with Meta AI, then DeviceSession -> Camera -> Stream.
///
/// ## Status
/// Ported to DAT SDK 1.1.1. Registration and camera streaming confirmed on Ray-Ban Meta glasses.
///
/// ## Issues
/// None
///
/// ## Todo
/// None

import Foundation
import Combine
import UIKit
import MWDATCore
import MWDATCamera

@MainActor
class RayBanManager: NSObject, ObservableObject, FrameSource {

    // MARK: - FrameSource Protocol

    @Published var latestFrame: Data?
    @Published var latestImage: UIImage?
    @Published private(set) var isRunning: Bool = false
    @Published private(set) var connectionStatus: FrameSourceStatus = .disconnected
    @Published var frameCount: Int = 0

    let sourceType: FrameSourceType = .rayBan

    // MARK: - State

    @Published var glassesName: String = "Not Connected"
    @Published var hasActiveDevice: Bool = false
    @Published var registrationState: String = "unregistered"
    @Published var isRegistered: Bool = false

    // DAT SDK
    private var deviceSession: DeviceSession?
    private var camera: Camera?
    private var deviceSelector: AutoDeviceSelector?
    private let listenerTokens = ListenerTokenBag()
    private var deviceMonitorTask: Task<Void, Never>?
    private var registrationTask: Task<Void, Never>?
    private var streamStartTask: Task<Void, Never>?

    private var frameInterval: TimeInterval = 1.0
    private var jpegQuality: CGFloat = 0.5
    private var lastCaptureTime: Date = .distantPast

    // MARK: - Configuration

    func configure(frameInterval: TimeInterval = 1.0, jpegQuality: CGFloat = 0.5) {
        self.frameInterval = frameInterval
        self.jpegQuality = jpegQuality
    }

    // MARK: - Registration (MUST complete before streaming)

    func startMonitoringRegistration() {
        let wearables = Wearables.shared
        registrationTask = Task { @MainActor in
            for await state in wearables.registrationStateStream() {
                switch state {
                case .registered:
                    self.registrationState = "registered"
                    self.isRegistered = true
                    print("[RayBan] Registration complete")
                case .registering:
                    self.registrationState = "registering"
                    print("[RayBan] Registration in progress...")
                case .available, .unavailable:
                    self.registrationState = "unregistered"
                    self.isRegistered = false
                    print("[RayBan] Not registered")
                @unknown default:
                    break
                }
            }
        }

        // Check current state
        let currentState = wearables.registrationState
        switch currentState {
        case .registered:
            isRegistered = true
            registrationState = "registered"
        case .registering:
            registrationState = "registering"
        case .available, .unavailable:
            registrationState = "unregistered"
        @unknown default:
            break
        }
    }

    func register() async {
        guard !isRegistered else {
            print("[RayBan] Already registered")
            return
        }

        do {
            print("[RayBan] Starting registration with Meta AI...")
            connectionStatus = .connecting
            try await Wearables.shared.startRegistration()
        } catch {
            print("[RayBan] Registration error: \(error)")
            connectionStatus = .error("Registration failed: \(error.localizedDescription)")
        }
    }

    // MARK: - FrameSource Implementation

    func start() throws {
        // streamStartTask covers the window before the stream reports .streaming,
        // where a second start() would hit DeviceSessionError.sessionAlreadyExists
        guard !isRunning, streamStartTask == nil else { return }

        // Re-check registration state directly from SDK
        let currentState = Wearables.shared.registrationState
        if currentState == .registered {
            isRegistered = true
            registrationState = "registered"
        }

        guard isRegistered else {
            print("[RayBan] Not registered (state: \(currentState)) — starting registration first")
            connectionStatus = .error("Tap 'Connect Glasses' in Settings to register with Meta AI first")
            Task { await register() }
            return
        }

        connectionStatus = .connecting
        streamStartTask = Task { @MainActor [weak self] in
            await self?.startDeviceSessionAndStream()
        }
    }

    func stop() {
        streamStartTask?.cancel()
        streamStartTask = nil
        // Stopping the session cascades to the camera and its stream
        deviceSession?.stop()
        listenerTokens.clear()
        deviceMonitorTask?.cancel()
        deviceMonitorTask = nil
        camera = nil
        deviceSession = nil
        deviceSelector = nil
        isRunning = false
        connectionStatus = .disconnected
        latestFrame = nil
        latestImage = nil
        glassesName = "Not Connected"
        hasActiveDevice = false
    }

    // MARK: - Session -> Camera -> Stream

    /// Connects to the glasses, attaches the camera, and starts streaming.
    /// A camera can only be added once the device session reports `.started`.
    private func startDeviceSessionAndStream() async {
        let wearables = Wearables.shared
        let selector = AutoDeviceSelector(wearables: wearables)
        deviceSelector = selector
        monitorActiveDevice(selector)

        // createSession throws noEligibleDevice if it runs before the selector has
        // found the glasses, which takes a moment after launch or registration
        print("[RayBan] Waiting for glasses to become active...")
        guard await waitForActiveDevice(selector), !Task.isCancelled else { return }

        do {
            print("[RayBan] Starting device session...")
            let session = try wearables.createSession(deviceSelector: selector)
            deviceSession = session
            // Subscribe before start() so the first transition is not missed
            let sessionStates = session.stateStream()
            observeSessionErrors(session)
            try session.start()

            guard await waitUntilStarted(sessionStates), !Task.isCancelled else {
                if !Task.isCancelled { reportError("Glasses session ended before it started.") }
                return
            }
            guard await ensureCameraPermission(), !Task.isCancelled else { return }

            // 30fps, high resolution (720x1280)
            let config = StreamConfiguration(videoCodec: .raw, resolution: .high, frameRate: 30)
            guard let camera = try session.addCamera(config: config) else {
                reportError("Glasses camera unavailable. Try again.")
                return
            }
            self.camera = camera
            observeStream(camera.stream)
            camera.stream.start()
            print("[RayBan] Stream start requested, state: \(camera.stream.state)")
        } catch {
            print("[RayBan] Session error: \(error)")
            reportSessionError(error.localizedDescription)
        }
    }

    private func monitorActiveDevice(_ selector: AutoDeviceSelector) {
        deviceMonitorTask = Task { @MainActor [weak self] in
            for await deviceId in selector.activeDeviceStream() {
                guard let self else { return }
                self.hasActiveDevice = deviceId != nil
                if let deviceId {
                    self.glassesName = Wearables.shared.deviceForIdentifier(deviceId)?.name ?? "Meta Glasses"
                    print("[RayBan] Device active: \(self.glassesName)")
                } else {
                    self.glassesName = "No Device"
                    print("[RayBan] No active device")
                }
            }
        }
    }

    /// Suspends until the glasses are connected and eligible; stop() cancels the wait.
    /// Returns false if the stream ends first (cancellation).
    private func waitForActiveDevice(_ selector: AutoDeviceSelector) async -> Bool {
        if selector.activeDevice != nil { return true }
        for await deviceId in selector.activeDeviceStream() where deviceId != nil {
            return true
        }
        return false
    }

    /// Returns false if the session stopped (or its state stream ended) before starting.
    private func waitUntilStarted(_ sessionStates: AsyncStream<DeviceSessionState>) async -> Bool {
        for await state in sessionStates {
            print("[RayBan] Session state: \(state)")
            if state == .started { return true }
            if state == .stopped { return false }
        }
        return false
    }

    /// Returns false only when the user explicitly denies camera access.
    private func ensureCameraPermission() async -> Bool {
        let wearables = Wearables.shared
        do {
            if try await wearables.checkPermissionStatus(.camera) == .granted { return true }
            print("[RayBan] Requesting camera permission (will open Meta AI)...")
            if try await wearables.requestPermission(.camera) == .granted { return true }
            reportError("Camera permission denied. Grant in Meta AI app.")
            return false
        } catch {
            // Developer Mode can make the permission query fail while streaming still works;
            // a real denial surfaces as StreamError.permissionDenied on the stream
            print("[RayBan] Permission check failed, attempting stream anyway: \(error)")
            return true
        }
    }

    private func observeSessionErrors(_ session: DeviceSession) {
        session.errorPublisher.listen { [weak self] (error: DeviceSessionError) in
            Task { @MainActor [weak self] in
                print("[RayBan] Session error: \(error)")
                self?.reportSessionError(error.localizedDescription)
            }
        }.store(in: listenerTokens)
    }

    /// Appends why each known pair of glasses can't be used, since the SDK's own
    /// session errors ("No eligible device") don't say which requirement failed.
    private func reportSessionError(_ message: String) {
        let hint = describeDeviceEligibility()
        print("[RayBan] Device eligibility: \(hint)")
        reportError("\(message). \(hint)")
    }

    private func describeDeviceEligibility() -> String {
        let wearables = Wearables.shared
        let devices = wearables.devices.compactMap { wearables.deviceForIdentifier($0) }
        guard !devices.isEmpty else { return "Meta AI has not shared any glasses with this app." }

        return devices.map { device in
            let name = device.nameOrId()
            switch device.compatibility() {
            case .deviceUpdateRequired:
                return "\(name): update the glasses firmware in Meta AI."
            case .sdkUpdateRequired:
                return "\(name): this app's Meta SDK is too old for these glasses."
            case .compatible, .undefined:
                break
            @unknown default:
                break
            }
            if device.linkState != .connected {
                return "\(name): not connected. Unfold the glasses and open Meta AI."
            }
            return "\(name): connected and compatible (\(device.deviceType().rawValue))."
        }.joined(separator: " ")
    }

    private func observeStream(_ stream: MWDATCamera.Stream) {
        stream.statePublisher.listen { [weak self] (state: StreamState) in
            Task { @MainActor [weak self] in
                guard let self else { return }
                print("[RayBan] Stream state: \(state)")
                switch state {
                case .streaming:
                    self.isRunning = true
                    self.connectionStatus = .connected
                case .stopped:
                    self.isRunning = false
                    // Keep the reason on screen when an error is what stopped the stream
                    if case .error = self.connectionStatus { return }
                    self.connectionStatus = .disconnected
                case .waitingForDevice, .starting, .stopping, .paused:
                    self.connectionStatus = .connecting
                @unknown default:
                    break
                }
            }
        }.store(in: listenerTokens)

        stream.videoFramePublisher.listen { [weak self] (videoFrame: VideoFrame) in
            Task { @MainActor [weak self] in
                guard let self, let uiImage = videoFrame.makeUIImage() else { return }

                // Always update preview
                self.latestImage = uiImage
                self.frameCount += 1

                // Throttle JPEG for Claude
                let now = Date()
                if now.timeIntervalSince(self.lastCaptureTime) >= self.frameInterval {
                    self.lastCaptureTime = now
                    if let jpegData = uiImage.jpegData(compressionQuality: self.jpegQuality) {
                        self.latestFrame = jpegData
                        print("[RayBan] Captured JPEG frame (\(jpegData.count) bytes)")
                    }
                }
            }
        }.store(in: listenerTokens)

        stream.errorPublisher.listen { [weak self] (error: StreamError) in
            Task { @MainActor [weak self] in
                print("[RayBan] Stream error: \(error)")
                self?.reportError(error.localizedDescription)
            }
        }.store(in: listenerTokens)
    }

    private func reportError(_ message: String) {
        connectionStatus = .error(message)
    }

    func consumeFrame() -> Data? {
        return latestFrame
    }

    func cleanup() {
        stop()
        registrationTask?.cancel()
        registrationTask = nil
    }
}
