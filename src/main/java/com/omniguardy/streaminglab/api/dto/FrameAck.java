package com.omniguardy.streaminglab.api.dto;

import com.omniguardy.streaminglab.frame.model.FrameRecord;
import io.swagger.v3.oas.annotations.media.Schema;

public record FrameAck(
        @Schema(description = "논리 프레임의 메타데이터 접수 여부", example = "true", requiredMode = Schema.RequiredMode.REQUIRED)
        boolean received,
        @Schema(description = "기존 동일 체크섬 요청의 현재 상태를 반환했는지 여부", example = "false",
                requiredMode = Schema.RequiredMode.REQUIRED) boolean duplicate,
        @Schema(description = "프레임 접수 및 분석 상태", requiredMode = Schema.RequiredMode.REQUIRED) FrameRecord frame) {
}
