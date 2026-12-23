package com.omniguardy.streaminglab.api.dto;

import io.swagger.v3.oas.annotations.media.Schema;

public final class StreamingRequests {

    private StreamingRequests() {}

    public record CreateSession(
            @Schema(description = "목표 FPS. 생략 시 서버 설정 사용", minimum = "1", example = "30",
                    requiredMode = Schema.RequiredMode.NOT_REQUIRED) Integer targetFps,
            @Schema(description = "목표 촬영 시간 밀리초. 목표 프레임 수는 서버 상한 이내",
                    minimum = "1", example = "7000", requiredMode = Schema.RequiredMode.NOT_REQUIRED) Long captureDurationMs) {}
}
