package com.omniguardy.streaminglab.session.model;

import com.omniguardy.streaminglab.exception.LabException;
import com.omniguardy.streaminglab.frame.model.FrameMetadata;
import com.omniguardy.streaminglab.frame.model.FrameRecord;
import io.swagger.v3.oas.annotations.media.Schema;
import com.omniguardy.streaminglab.monitoring.SessionMetrics;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.HashMap;
import java.util.Map;
import java.util.function.LongSupplier;
import java.util.TreeMap;
import java.util.UUID;
import org.springframework.http.HttpStatus;

public final class StreamingSession {

    public enum State { OPEN, FINALIZING, COMPLETE, INCOMPLETE }
    public enum CaptureState { AWAITING_REPORT, COMPLETE }
    public enum TransmissionState { AWAITING_FRAMES, RECEIVING, COMPLETE }
    public enum AnalysisState { AWAITING_FRAMES, PROCESSING, COMPLETE, INCOMPLETE }

    public record CaptureReport(
            @Schema(description = "실제 생성 프레임 수. 생략 불가, 서버 설정 상한까지 허용", minimum = "0", example = "1",
                    requiredMode = Schema.RequiredMode.REQUIRED) Integer actualGeneratedFrames,
            @Schema(description = "카메라 촬영 시작 시각", example = "2026-01-01T00:00:00Z",
                    requiredMode = Schema.RequiredMode.REQUIRED) Instant startedAt,
            @Schema(description = "촬영 시작 이상인 카메라 촬영 완료 시각", example = "2026-01-01T00:00:07Z",
                    requiredMode = Schema.RequiredMode.REQUIRED) Instant completedAt) {}

    public record Reception(FrameRecord frame, boolean duplicate) {}

    public record Snapshot(
            @Schema(description = "세션 UUID") UUID sessionId,
            @Schema(description = "세션 최종화 상태", example = "FINALIZING") State state,
            @Schema(description = "실제 생성 수 보고 진행 상태") CaptureState captureState,
            @Schema(description = "프레임 전송 종료 보고 상태") TransmissionState transmissionState,
            @Schema(description = "분석 진행 및 최종 상태") AnalysisState analysisState,
            @Schema(description = "세션의 목표 FPS", minimum = "1", example = "30") int targetFps,
            @Schema(type = "string", description = "목표 촬영 시간", example = "PT7S") Duration captureDuration,
            @Schema(description = "목표 FPS와 촬영 시간에서 계산한 프레임 수", example = "210") int targetFrames,
            @Schema(description = "촬영 종료 보고에서 확정된 실제 생성 수", nullable = true) Integer actualGeneratedFrames,
            @Schema(description = "서버에서 예약한 서로 다른 Sequence 수") int receivedFrames,
            @Schema(description = "예약·대기·분석 중인 프레임의 합계") int processingFrames,
            @Schema(description = "Vision 분석 성공 프레임 수") int succeededFrames,
            @Schema(description = "최종 실패 프레임 수") int failedFrames,
            @Schema(description = "동일 체크섬 중복 요청 수") long duplicateRequests,
            @Schema(description = "이미 접수한 Sequence의 체크섬 충돌 요청 수") long checksumConflicts,
            @Schema(description = "접수 시 역순으로 확인된 고유 프레임 수") int outOfOrderFrames,
            @Schema(description = "서버 세션 생성 시각") Instant createdAt,
            @Schema(description = "촬영 보고의 카메라 시작 시각", nullable = true) Instant captureStartedAt,
            @Schema(description = "촬영 보고의 카메라 종료 시각", nullable = true) Instant captureCompletedAt,
            @Schema(description = "첫 고유 프레임의 서버 접수 시각", nullable = true) Instant transmissionStartedAt,
            @Schema(description = "서버가 전송 종료 보고를 수락한 시각", nullable = true) Instant transmissionCompletedAt,
            @Schema(description = "첫 프레임의 Vision 처리 시작 시각", nullable = true) Instant analysisStartedAt,
            @Schema(description = "세션 전체 분석 결과를 확정한 서버 시각", nullable = true) Instant analysisCompletedAt,
            @Schema(description = "세션 최종 상태 확정 시각", nullable = true) Instant terminalAt,
            @Schema(description = "Worker 대기 또는 할당 후 분석 시작 전인 프레임") int queuedFrames,
            @Schema(description = "Vision 분석 처리 중인 프레임") int analyzingFrames,
            @Schema(description = "세션 생성부터 최종 상태 확정까지 나노초", nullable = true) Long sessionElapsedNanos,
            @Schema(description = "전송 종료부터 최종 상태 확정까지 나노초", nullable = true) Long closingDelayNanos,
            @Schema(description = "정상·지연 실험 세션 분류") String sessionClass,
            @Schema(description = "서버 촬영 보고 접수부터 분석 확정까지 나노초", nullable = true) Long captureToAnalysisNanos,
            @Schema(description = "JVM monotonic 첫 프레임 접수 시점", nullable = true) Long firstReceptionTickNanos,
            @Schema(description = "JVM monotonic 세션 최종화 시점", nullable = true) Long terminalTickNanos) {}

    public record Result(Snapshot session,
                         @Schema(description = "촬영 보고 이후 실제 생성 범위에서 미수신인 Sequence") List<Integer> missingSequences,
                         @Schema(description = "예약·대기·분석 중인 Sequence") List<Integer> pendingSequences,
                         @Schema(description = "실패가 확정된 Sequence") List<Integer> failedSequences,
                         @Schema(description = "이미 수신한 최대 Sequence보다 작게 도착한 Sequence") List<Integer> outOfOrderSequences,
                         @Schema(description = "Sequence 순으로 정렬한 프레임별 결과") List<FrameRecord> frames) {}

    private final UUID id;
    private final int targetFps;
    private final Duration captureDuration;
    private final int targetFrames;
    private final int maxFrames;
    private final Clock clock;
    private final LongSupplier ticker;
    private final long createdTick;
    private final SessionMetrics metrics;
    private final SessionMetrics.Group group;
    private final Map<Integer, Long> receivedTicks = new HashMap<>();
    private final Map<Integer, Long> queuedTicks = new HashMap<>();
    private long captureTick;
    private long closingTick;
    private Long sessionElapsed;
    private Long closingDelay;
    private Long captureToAnalysis;
    private Long firstReceptionTick;
    private Long terminalTick;
    private final Instant createdAt;
    private final TreeMap<Integer, FrameRecord> frames = new TreeMap<>();
    private final BitSet succeeded = new BitSet();
    private final List<Integer> outOfOrder = new ArrayList<>();

    private CaptureReport capture;
    private Instant transmissionStartedAt;
    private Instant transmissionCompletedAt;
    private Instant analysisStartedAt;
    private Instant analysisCompletedAt;
    private Instant terminalAt;
    private Instant lastActivityAt;
    private int inFlight;
    private int queued;
    private int analyzing;
    private int failedCount;
    private int succeededCount;
    private long duplicateCount;
    private long conflictCount;
    private boolean closed;

    public StreamingSession(UUID id, int targetFps, Duration duration, int maxFrames, Clock clock) {
        this(id, targetFps, duration, maxFrames, clock, System::nanoTime, SessionMetrics.Group.NORMAL, null);
    }

    public StreamingSession(UUID id, int targetFps, Duration duration, int maxFrames, Clock clock,
                            LongSupplier ticker, SessionMetrics.Group group, SessionMetrics metrics) {
        this.ticker = ticker;
        this.createdTick = ticker.getAsLong();
        this.group = group;
        this.metrics = metrics;
        this.id = id;
        this.targetFps = targetFps;
        this.captureDuration = duration;
        // 촬영 창에 포함되는 첫 슬롯은 0초이며, 마지막 슬롯은 종료 시각보다 앞서야 한다.
        this.targetFrames = Math.toIntExact(duration.multipliedBy(targetFps).plusNanos(999_999_999).getSeconds());
        this.maxFrames = maxFrames;
        this.clock = clock;
        this.createdAt = clock.instant();
        this.lastActivityAt = createdAt;
    }

    public synchronized Reception receive(FrameMetadata metadata) {
        ensureOpen();
        int sequence = metadata.sequence();
        validateSequence(sequence);
        FrameRecord previous = frames.get(sequence);
        if (previous != null) {
            if (!previous.metadata().sha256().equals(metadata.sha256())) {
                conflictCount++;
                throw conflict("CHECKSUM_CONFLICT", "Sequence already has a different checksum");
            }
            duplicateCount++;
            return new Reception(previous, true);
        }

        if (transmissionCompletedAt != null) {
            throw conflict("TRANSMISSION_CLOSED", "Transmission has already completed");
        }
        if (capture != null && sequence > capture.actualGeneratedFrames()) {
            throw conflict("SEQUENCE_OUTSIDE_CAPTURE", "Sequence exceeds the reported frame count");
        }

        // 프레임 예약과 순서 검사를 한 세션 락에서 처리해 동시 중복 분석을 막는다.
        Instant now = touch();
        long receivedTick = ticker.getAsLong();
        if (transmissionStartedAt == null) {
            transmissionStartedAt = now;
            firstReceptionTick = receivedTick;
        }
        if (!frames.isEmpty() && sequence < frames.lastKey()) {
            outOfOrder.add(sequence);
        }
        FrameRecord received = new FrameRecord(metadata, now, null, null, FrameRecord.State.RECEIVED, null, null);
        frames.put(sequence, received);
        receivedTicks.put(sequence, receivedTick);
        inFlight++;
        return new Reception(received, false);
    }

    public synchronized FrameRecord queue(int sequence, String medium) {
        var frame = frames.get(sequence);
        if (frame.state() != FrameRecord.State.RECEIVED) {
            throw new IllegalStateException("Expected a reserved frame");
        }
        var queuedFrame = frame.queue(touch(), medium);
        frames.put(sequence, queuedFrame);
        queuedTicks.put(sequence, ticker.getAsLong());
        queued++;
        return queuedFrame;
    }

    public synchronized void markDispatched(int sequence) {
        frames.compute(sequence, (key, frame) -> {
            if (frame.state() != FrameRecord.State.QUEUED) {
                throw new IllegalStateException("Expected a queued frame");
            }
            return frame.dispatch(touch(), ticker.getAsLong() - queuedTicks.remove(sequence));
        });
    }

    public synchronized FrameRecord startAnalysis(int sequence) {
        var frame = frames.get(sequence);
        switch (frame.state()) {
            case QUEUED -> queued--;
            case RECEIVED -> { }
            default -> throw new IllegalStateException("Expected a pending frame");
        }
        analyzing++;
        Instant now = touch();
        if (analysisStartedAt == null) {
            analysisStartedAt = now;
        }
        var started = frame.start(now);
        frames.put(sequence, started);
        return started;
    }

    public synchronized FrameRecord finishAnalysis(int sequence, String failure, Long visionElapsedNanos) {
        Instant now = touch();
        var previous = frames.get(sequence);
        switch (previous.state()) {
            case QUEUED -> queued--;
            case PROCESSING -> analyzing--;
            case RECEIVED -> { }
            case FAILED, SUCCEEDED -> throw new IllegalStateException("Frame already finalized");
        }
        long elapsed = ticker.getAsLong() - receivedTicks.remove(sequence);
        queuedTicks.remove(sequence);
        FrameRecord finished = previous.finish(now, failure, visionElapsedNanos, elapsed);
        frames.put(sequence, finished);
        inFlight--;
        if (failure == null) {
            succeeded.set(sequence);
            succeededCount++;
        } else {
            failedCount++;
        }
        if (metrics != null) {
            metrics.frame(group, failure == null, elapsed);
        }
        updateCompletion(now);
        return finished;
    }

    public synchronized void failIfPending(int sequence, String failure) {
        var frame = frames.get(sequence);
        if (frame != null && frame.state() != FrameRecord.State.SUCCEEDED && frame.state() != FrameRecord.State.FAILED) {
            finishAnalysis(sequence, failure, null);
        }
    }

    public synchronized Snapshot reportCapture(CaptureReport report) {
        ensureOpen();
        if (report.actualGeneratedFrames() == null || report.actualGeneratedFrames() < 0 || report.actualGeneratedFrames() > maxFrames
                || report.startedAt() == null || report.completedAt() == null
                || report.completedAt().isBefore(report.startedAt())) {
            throw new LabException(HttpStatus.BAD_REQUEST, "INVALID_CAPTURE_REPORT", "Invalid frame count or capture timestamps");
        }
        if (capture != null) {
            if (!capture.equals(report)) {
                throw conflict("CAPTURE_ALREADY_REPORTED", "Capture report cannot change");
            }
            return snapshot();
        }
        if (!frames.isEmpty() && frames.lastKey() > report.actualGeneratedFrames()) {
            throw conflict("CAPTURE_COUNT_CONFLICT", "Capture count is lower than a received sequence");
        }
        capture = report;
        captureTick = ticker.getAsLong();
        updateCompletion(touch());
        return snapshot();
    }

    public synchronized Snapshot completeTransmission() {
        ensureOpen();
        if (capture == null) {
            throw conflict("CAPTURE_NOT_REPORTED", "Report capture before completing transmission");
        }
        if (transmissionCompletedAt == null) {
            transmissionCompletedAt = touch();
            closingTick = ticker.getAsLong();
            updateCompletion(transmissionCompletedAt);
        }
        return snapshot();
    }

    public synchronized Snapshot snapshot() {
        ensureOpen();
        State state = State.OPEN;
        if (transmissionCompletedAt != null) {
            state = inFlight > 0 ? State.FINALIZING : (allSucceeded() ? State.COMPLETE : State.INCOMPLETE);
        }
        AnalysisState analysis = AnalysisState.AWAITING_FRAMES;
        if (allSucceeded()) {
            analysis = AnalysisState.COMPLETE;
        } else if (inFlight > 0) {
            analysis = AnalysisState.PROCESSING;
        } else if (analysisCompletedAt != null) {
            analysis = AnalysisState.INCOMPLETE;
        }

        TransmissionState transmission = TransmissionState.AWAITING_FRAMES;
        if (transmissionCompletedAt != null) {
            transmission = TransmissionState.COMPLETE;
        } else if (transmissionStartedAt != null) {
            transmission = TransmissionState.RECEIVING;
        }

        return new Snapshot(id, state, capture == null ? CaptureState.AWAITING_REPORT : CaptureState.COMPLETE,
                transmission, analysis, targetFps, captureDuration, targetFrames,
                capture == null ? null : capture.actualGeneratedFrames(), frames.size(), inFlight, succeededCount,
                failedCount, duplicateCount, conflictCount, outOfOrder.size(), createdAt,
                capture == null ? null : capture.startedAt(), capture == null ? null : capture.completedAt(),
                transmissionStartedAt, transmissionCompletedAt, analysisStartedAt, analysisCompletedAt, terminalAt, queued, analyzing,
                sessionElapsed, closingDelay, group.label(), captureToAnalysis, firstReceptionTick, terminalTick);
    }

    public synchronized Result result() {
        Snapshot summary = snapshot();
        List<Integer> missing = new ArrayList<>();
        List<Integer> pending = new ArrayList<>();
        List<Integer> failed = new ArrayList<>();
        if (capture != null) {
            for (int sequence = 1; sequence <= capture.actualGeneratedFrames(); sequence++) {
                if (!frames.containsKey(sequence)) {
                    missing.add(sequence);
                }
            }
        }
        for (FrameRecord frame : frames.values()) {
            switch (frame.state()) {
                case RECEIVED, QUEUED, PROCESSING -> pending.add(frame.metadata().sequence());
                case FAILED -> failed.add(frame.metadata().sequence());
                case SUCCEEDED -> { }
            }
        }
        return new Result(summary, missing, pending, failed, List.copyOf(outOfOrder), List.copyOf(frames.values()));
    }

    public synchronized boolean hasFrame(int sequence) {
        ensureOpen();
        return frames.containsKey(sequence);
    }

    public synchronized boolean isActive() {
        return !closed && terminalAt == null;
    }

    public synchronized void closeForDeletion() {
        ensureOpen();
        if (inFlight > 0) {
            throw conflict("ANALYSIS_IN_PROGRESS", "Wait for in-flight analysis to finish");
        }
        close();
    }

    public synchronized boolean closeIfExpired(Instant now, Duration terminalRetention, Duration idleRetention) {
        if (closed || inFlight > 0) {
            return false;
        }
        Instant expiresAt = terminalAt == null ? lastActivityAt.plus(idleRetention) : terminalAt.plus(terminalRetention);
        if (now.isBefore(expiresAt)) {
            return false;
        }
        close();
        return true;
    }

    private void close() {
        closed = true;
        frames.clear();
        succeeded.clear();
        outOfOrder.clear();
    }

    private void updateCompletion(Instant now) {
        // 보고 이후에는 모든 수신 Sequence가 실제 범위 안에 있다.
        boolean allExpectedReceived = capture != null && frames.size() == capture.actualGeneratedFrames();
        if (analysisCompletedAt == null && inFlight == 0 && (allExpectedReceived || transmissionCompletedAt != null)) {
            analysisCompletedAt = now;
            captureToAnalysis = ticker.getAsLong() - captureTick;
            if (metrics != null) {
                metrics.analysis(group, allSucceeded(), captureToAnalysis);
            }
        }
        if (terminalAt == null && transmissionCompletedAt != null && inFlight == 0) {
            terminalAt = now;
            terminalTick = ticker.getAsLong();
            sessionElapsed = terminalTick - createdTick;
            closingDelay = terminalTick - closingTick;
            if (metrics != null) {
                metrics.terminal(group, allSucceeded(), sessionElapsed, closingDelay);
            }
        }
    }

    private boolean allSucceeded() {
        // 실제 생성 범위의 첫 미성공 Sequence를 검사한다. 단순 집계 일치로 완료하지 않는다.
        return capture != null && inFlight == 0 && failedCount == 0
                && succeeded.nextClearBit(1) > capture.actualGeneratedFrames();
    }

    private void validateSequence(int sequence) {
        if (sequence < 1 || sequence > maxFrames) {
            throw new LabException(HttpStatus.BAD_REQUEST, "INVALID_SEQUENCE", "Sequence is outside the configured range");
        }
    }

    private Instant touch() {
        lastActivityAt = clock.instant();
        return lastActivityAt;
    }

    private void ensureOpen() {
        if (closed) {
            throw unknownSession();
        }
    }

    public static LabException unknownSession() {
        return new LabException(HttpStatus.NOT_FOUND, "SESSION_NOT_FOUND", "Session does not exist");
    }

    private static LabException conflict(String code, String message) {
        return new LabException(HttpStatus.CONFLICT, code, message);
    }
}
