package com.omniguardy.streaminglab.frame.model;

import java.time.Instant;
import java.util.UUID;

public record FrameMetadata(UUID sessionId, int sequence, Instant generatedAt, int size, String sha256) {
}
