package com.omniguardy.streaminglab.frame.model;

import java.time.Instant;

public record FrameRecord(FrameMetadata metadata, Instant receivedAt, Instant analysisStartedAt,
                          Instant analysisCompletedAt, State state, String failure, Long visionElapsedNanos) {

    public enum State { RECEIVED, PROCESSING, SUCCEEDED, FAILED }

    public FrameRecord start(Instant at) {
        return new FrameRecord(metadata, receivedAt, at, null, State.PROCESSING, null, null);
    }

    public FrameRecord finish(Instant at, String failure, Long visionElapsedNanos) {
        return new FrameRecord(metadata, receivedAt, analysisStartedAt, at,
                failure == null ? State.SUCCEEDED : State.FAILED, failure, visionElapsedNanos);
    }
}
