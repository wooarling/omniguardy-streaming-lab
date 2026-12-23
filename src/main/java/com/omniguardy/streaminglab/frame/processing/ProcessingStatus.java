package com.omniguardy.streaminglab.frame.processing;

import io.swagger.v3.oas.annotations.media.Schema;

public record ProcessingStatus(
        @Schema(description = "서버 처리 전략", example = "ASYNC_SESSION_FAIR") String strategy,
        @Schema(description = "실험 보호 상태", allowableValues = {"READY", "RUNNING", "ABORTED", "STOPPED"}) String state,
        @Schema(description = "실험을 중단한 원인", example = "HEAP_LIMIT", nullable = true) String stopReason,
        @Schema(description = "메모리와 파일 Queue의 현재 적체량") int queuedFrames,
        @Schema(description = "프로세스에서 관측한 최대 적체량") int queueHighWater,
        @Schema(description = "대기 중 JPEG를 메모리에 보유한 프레임 수") int memoryFrames,
        @Schema(description = "대기 중 메모리 JPEG 바이트 수") long queueBytes,
        @Schema(description = "프로세스에서 관측한 최대 대기 JPEG 바이트 수") long queueBytesHighWater,
        @Schema(description = "작업 할당을 받은 Worker 수. 동기 전략에서는 활성 Vision 슬롯 수") int activeWorkers,
        @Schema(description = "예약 또는 보관 중인 스풀 파일 수") int diskFiles,
        @Schema(description = "예약 또는 보관 중인 스풀 JPEG 바이트 수") long diskBytes) {
    public static ProcessingStatus sync(int active) {
        return new ProcessingStatus("SYNC", "RUNNING", null, 0, 0, 0, 0, 0, active, 0, 0);
    }
}
