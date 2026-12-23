package com.omniguardy.streaminglab.frame.model;

import io.swagger.v3.oas.annotations.media.Schema;
import java.time.Duration;
import java.time.Instant;

public record FrameRecord(
        @Schema(description = "논리 프레임 식별자와 입력 메타데이터", requiredMode = Schema.RequiredMode.REQUIRED)
        FrameMetadata metadata,
        @Schema(description = "서버가 Sequence를 접수한 시각", requiredMode = Schema.RequiredMode.REQUIRED) Instant receivedAt,
        @Schema(description = "Vision 처리 시작 시각", nullable = true) Instant analysisStartedAt,
        @Schema(description = "프레임 성공 또는 실패 확정 시각", nullable = true) Instant analysisCompletedAt,
        @Schema(description = "프레임 상태. SUCCEEDED가 분석 성공", example = "QUEUED", requiredMode = Schema.RequiredMode.REQUIRED)
        State state,
        @Schema(description = "최종 실패 코드", example = "QUEUE_DROPPED", nullable = true) String failure,
        @Schema(description = "Vision 호출 및 내부 재시도를 포함한 처리 경과 나노초", nullable = true) Long visionElapsedNanos,
        @Schema(description = "Worker 대기열 등록 시각", nullable = true) Instant queuedAt,
        @Schema(description = "대기 중 JPEG 저장 위치", allowableValues = {"MEMORY", "DISK"}, nullable = true) String queueMedium,
        @Schema(description = "Queue 등록부터 Worker 할당까지 나노초", nullable = true) Long queueWaitNanos,
        @Schema(description = "기존 카메라 생성 시각 기준 경과 나노초. 서로 다른 시계이므로 성능 집계에서 제외", nullable = true) Long endToEndNanos,
        @Schema(description = "Worker 할당 시각", nullable = true) Instant dequeuedAt,
        @Schema(description = "서버 프레임 접수부터 처리 확정까지 monotonic 나노초", nullable = true) Long serverElapsedNanos) {

    public enum State { RECEIVED, QUEUED, PROCESSING, SUCCEEDED, FAILED }

    public FrameRecord(FrameMetadata metadata, Instant receivedAt, Instant analysisStartedAt,
                       Instant analysisCompletedAt, State state, String failure, Long visionElapsedNanos) {
        this(metadata, receivedAt, analysisStartedAt, analysisCompletedAt, state, failure, visionElapsedNanos,
                null, null, null, null, null, null);
    }

    public FrameRecord queue(Instant at, String medium) {
        return new FrameRecord(metadata, receivedAt, null, null, State.QUEUED, null, null, at, medium, null, null, null, null);
    }

    public FrameRecord dispatch(Instant at, long wait) {
        return new FrameRecord(metadata, receivedAt, null, null, state, null, null, queuedAt, queueMedium,
                wait, null, at, null);
    }

    public FrameRecord start(Instant at) {
        return new FrameRecord(metadata, receivedAt, at, null, State.PROCESSING, null, null,
                queuedAt, queueMedium, queueWaitNanos, null, dequeuedAt, null);
    }

    public FrameRecord finish(Instant at, String failure, Long visionElapsedNanos, long serverElapsed) {
        long legacyElapsed;
        try {
            legacyElapsed = Duration.between(metadata.generatedAt(), at).toNanos();
        } catch (ArithmeticException ex) {
            legacyElapsed = metadata.generatedAt().isAfter(at) ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
        return new FrameRecord(metadata, receivedAt, analysisStartedAt, at,
                failure == null ? State.SUCCEEDED : State.FAILED, failure, visionElapsedNanos,
                queuedAt, queueMedium, queueWaitNanos, legacyElapsed, dequeuedAt, serverElapsed);
    }
}
