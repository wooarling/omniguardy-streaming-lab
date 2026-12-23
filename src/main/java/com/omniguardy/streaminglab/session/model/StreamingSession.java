package com.omniguardy.streaminglab.session.model;

import com.omniguardy.streaminglab.exception.LabException;
import com.omniguardy.streaminglab.frame.model.FrameMetadata;
import com.omniguardy.streaminglab.frame.model.FrameRecord;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.TreeMap;
import java.util.UUID;
import org.springframework.http.HttpStatus;

public final class StreamingSession {

    public enum State { OPEN, FINALIZING, COMPLETE, INCOMPLETE }
    public enum CaptureState { AWAITING_REPORT, COMPLETE }
    public enum TransmissionState { AWAITING_FRAMES, RECEIVING, COMPLETE }
    public enum AnalysisState { AWAITING_FRAMES, PROCESSING, COMPLETE, INCOMPLETE }

    public record CaptureReport(Integer actualGeneratedFrames, Instant startedAt, Instant completedAt) {}

    public record Reception(FrameRecord frame, boolean duplicate) {}

    public record Snapshot(UUID sessionId, State state, CaptureState captureState,
                           TransmissionState transmissionState, AnalysisState analysisState,
                           int targetFps, Duration captureDuration, int targetFrames, Integer actualGeneratedFrames,
                           int receivedFrames, int processingFrames, int succeededFrames, int failedFrames,
                           long duplicateRequests, long checksumConflicts, int outOfOrderFrames,
                           Instant createdAt, Instant captureStartedAt, Instant captureCompletedAt,
                           Instant transmissionStartedAt, Instant transmissionCompletedAt,
                           Instant analysisStartedAt, Instant analysisCompletedAt, Instant terminalAt) {}

    public record Result(Snapshot session, List<Integer> missingSequences, List<Integer> pendingSequences,
                         List<Integer> failedSequences, List<Integer> outOfOrderSequences, List<FrameRecord> frames) {}

    private final UUID id;
    private final int targetFps;
    private final Duration captureDuration;
    private final int targetFrames;
    private final int maxFrames;
    private final Clock clock;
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
    private int failedCount;
    private int succeededCount;
    private long duplicateCount;
    private long conflictCount;
    private boolean closed;

    public StreamingSession(UUID id, int targetFps, Duration duration, int maxFrames, Clock clock) {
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
        if (transmissionStartedAt == null) {
            transmissionStartedAt = now;
        }
        if (!frames.isEmpty() && sequence < frames.lastKey()) {
            outOfOrder.add(sequence);
        }
        FrameRecord received = new FrameRecord(metadata, now, null, null, FrameRecord.State.RECEIVED, null, null);
        frames.put(sequence, received);
        inFlight++;
        return new Reception(received, false);
    }

    public synchronized void startAnalysis(int sequence) {
        Instant now = touch();
        if (analysisStartedAt == null) {
            analysisStartedAt = now;
        }
        frames.compute(sequence, (key, frame) -> frame.start(now));
    }

    public synchronized FrameRecord finishAnalysis(int sequence, String failure, Long visionElapsedNanos) {
        Instant now = touch();
        FrameRecord finished = frames.compute(sequence, (key, frame) -> frame.finish(now, failure, visionElapsedNanos));
        inFlight--;
        if (failure == null) {
            succeeded.set(sequence);
            succeededCount++;
        } else {
            failedCount++;
        }
        updateCompletion(now);
        return finished;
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
                transmissionStartedAt, transmissionCompletedAt, analysisStartedAt, analysisCompletedAt, terminalAt);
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
                case RECEIVED, PROCESSING -> pending.add(frame.metadata().sequence());
                case FAILED -> failed.add(frame.metadata().sequence());
                case SUCCEEDED -> { }
            }
        }
        return new Result(summary, missing, pending, failed, List.copyOf(outOfOrder), List.copyOf(frames.values()));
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
        }
        if (terminalAt == null && transmissionCompletedAt != null && inFlight == 0) {
            terminalAt = now;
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
