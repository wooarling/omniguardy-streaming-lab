package com.omniguardy.streaminglab.frame.model;

import io.swagger.v3.oas.annotations.media.Schema;
import java.time.Instant;
import java.util.UUID;

public record FrameMetadata(
        @Schema(description = "세션 UUID", requiredMode = Schema.RequiredMode.REQUIRED) UUID sessionId,
        @Schema(description = "실제 생성 순번", minimum = "1", example = "1", requiredMode = Schema.RequiredMode.REQUIRED) int sequence,
        @Schema(description = "카메라 생성 시각", example = "2026-01-01T00:00:00Z", requiredMode = Schema.RequiredMode.REQUIRED)
        Instant generatedAt,
        @Schema(description = "JPEG 바이트 수", minimum = "4", example = "9841", requiredMode = Schema.RequiredMode.REQUIRED)
        int size,
        @Schema(description = "검증된 JPEG SHA-256", minLength = 64, maxLength = 64, pattern = "[0-9a-f]{64}",
                requiredMode = Schema.RequiredMode.REQUIRED) String sha256) {
}
