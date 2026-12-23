package com.omniguardy.streaminglab.api.docs;

import com.omniguardy.streaminglab.api.dto.FrameAck;
import com.omniguardy.streaminglab.api.dto.StreamingRequests.CreateSession;
import com.omniguardy.streaminglab.exception.ApiExceptionHandler.ErrorResponse;
import com.omniguardy.streaminglab.frame.processing.ProcessingStatus;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.ExampleObject;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.UUID;
import org.springframework.http.ResponseEntity;

@Tag(name = "스트리밍 세션", description = "세션 생성, JPEG 전송, 정합성 및 처리 상태 조회")
public interface StreamingControllerDocs {

    String ID = "f31a08dd-27aa-4d22-8a4d-8656db3c1234";
    String AT = "2026-01-01T00:00:00Z";
    String SHA = "a9d9d5df158188e6bfadf9dd9bdbd0c3d584c334d5880184c3db2548d42b43e7";
    String NOT_FOUND = """
            {"code":"SESSION_NOT_FOUND","message":"Session does not exist"}
            """;
    String INVALID_REQUEST = """
            {"code":"INVALID_REQUEST","message":"Invalid path, headers or JSON body"}
            """;
    String CREATED = """
            {"sessionId":"f31a08dd-27aa-4d22-8a4d-8656db3c1234","state":"OPEN","captureState":"AWAITING_REPORT",
             "transmissionState":"AWAITING_FRAMES","analysisState":"AWAITING_FRAMES","targetFps":30,
             "captureDuration":"PT7S","targetFrames":210,"actualGeneratedFrames":null,"receivedFrames":0,
             "processingFrames":0,"succeededFrames":0,"failedFrames":0,"duplicateRequests":0,"checksumConflicts":0,
             "outOfOrderFrames":0,"createdAt":"2026-01-01T00:00:00Z","captureStartedAt":null,"captureCompletedAt":null,
             "transmissionStartedAt":null,"transmissionCompletedAt":null,"analysisStartedAt":null,
             "analysisCompletedAt":null,"terminalAt":null,"queuedFrames":0,"analyzingFrames":0,
             "sessionElapsedNanos":null,"closingDelayNanos":null,"sessionClass":"normal","captureToAnalysisNanos":null,"firstReceptionTickNanos":null,"terminalTickNanos":null}
            """;
    String CAPTURED = """
            {"sessionId":"f31a08dd-27aa-4d22-8a4d-8656db3c1234","state":"OPEN","captureState":"COMPLETE",
             "transmissionState":"RECEIVING","analysisState":"PROCESSING","targetFps":30,"captureDuration":"PT7S",
             "targetFrames":210,"actualGeneratedFrames":1,"receivedFrames":1,"processingFrames":1,"succeededFrames":0,
             "failedFrames":0,"duplicateRequests":0,"checksumConflicts":0,"outOfOrderFrames":0,
             "createdAt":"2026-01-01T00:00:00Z","captureStartedAt":"2026-01-01T00:00:00Z",
             "captureCompletedAt":"2026-01-01T00:00:07Z","transmissionStartedAt":"2026-01-01T00:00:01Z",
             "transmissionCompletedAt":null,"analysisStartedAt":null,"analysisCompletedAt":null,"terminalAt":null,
             "queuedFrames":1,"analyzingFrames":0,"sessionElapsedNanos":null,"closingDelayNanos":null,"sessionClass":"normal","captureToAnalysisNanos":null,"firstReceptionTickNanos":null,"terminalTickNanos":null}
            """;
    String METADATA = "\"metadata\":{\"sessionId\":\"" + ID + "\",\"sequence\":1,\"generatedAt\":\"" + AT
            + "\",\"size\":9841,\"sha256\":\"" + SHA + "\"},";
    String ACK = "{\"received\":true,\"duplicate\":false,\"frame\":{" + METADATA + "\"receivedAt\":\"" + AT + "\",";
    String SUCCESS = ACK + """
            "analysisStartedAt":"2026-01-01T00:00:00Z","analysisCompletedAt":"2026-01-01T00:00:00.020Z",
            "state":"SUCCEEDED","failure":null,"visionElapsedNanos":20000000,"queuedAt":null,"queueMedium":null,
            "queueWaitNanos":null,"endToEndNanos":20000000,"dequeuedAt":null,"serverElapsedNanos":20000000}}
            """;
    String QUEUED = ACK + """
            "analysisStartedAt":null,"analysisCompletedAt":null,"state":"QUEUED","failure":null,
            "visionElapsedNanos":null,"queuedAt":"2026-01-01T00:00:00Z","queueMedium":"MEMORY",
            "queueWaitNanos":null,"endToEndNanos":null,"dequeuedAt":null,"serverElapsedNanos":null}}
            """;
    String DROP = ACK + """
            "analysisStartedAt":null,"analysisCompletedAt":"2026-01-01T00:00:00Z","state":"FAILED",
            "failure":"QUEUE_DROPPED","visionElapsedNanos":null,"queuedAt":null,"queueMedium":null,
            "queueWaitNanos":null,"endToEndNanos":0,"dequeuedAt":null,"serverElapsedNanos":0}}
            """;
    String VISION_ERROR = ACK + """
            "analysisStartedAt":"2026-01-01T00:00:00Z","analysisCompletedAt":"2026-01-01T00:00:02Z","state":"FAILED",
            "failure":"VISION_HTTP_500","visionElapsedNanos":2000000000,"queuedAt":null,"queueMedium":null,
            "queueWaitNanos":null,"endToEndNanos":2000000000,"dequeuedAt":null,"serverElapsedNanos":2000000000}}
            """;
    String VISION_TIMEOUT = ACK + """
            "analysisStartedAt":"2026-01-01T00:00:00Z","analysisCompletedAt":"2026-01-01T00:00:02Z","state":"FAILED",
            "failure":"VISION_TIMEOUT","visionElapsedNanos":2000000000,"queuedAt":null,"queueMedium":null,
            "queueWaitNanos":null,"endToEndNanos":2000000000,"dequeuedAt":null,"serverElapsedNanos":2000000000}}
            """;
    String STOPPED = ACK + """
            "analysisStartedAt":null,"analysisCompletedAt":"2026-01-01T00:00:00Z","state":"FAILED",
            "failure":"EXPERIMENT_STOPPED","visionElapsedNanos":null,"queuedAt":null,"queueMedium":null,
            "queueWaitNanos":null,"endToEndNanos":0,"dequeuedAt":null,"serverElapsedNanos":0}}
            """;
    String SEALED = """
            {"sessionId":"f31a08dd-27aa-4d22-8a4d-8656db3c1234","state":"FINALIZING","captureState":"COMPLETE",
             "transmissionState":"COMPLETE","analysisState":"PROCESSING","targetFps":30,"captureDuration":"PT7S",
             "targetFrames":210,"actualGeneratedFrames":1,"receivedFrames":1,"processingFrames":1,"succeededFrames":0,
             "failedFrames":0,"duplicateRequests":0,"checksumConflicts":0,"outOfOrderFrames":0,
             "createdAt":"2026-01-01T00:00:00Z","captureStartedAt":"2026-01-01T00:00:00Z",
             "captureCompletedAt":"2026-01-01T00:00:07Z","transmissionStartedAt":"2026-01-01T00:00:01Z",
             "transmissionCompletedAt":"2026-01-01T00:00:07Z","analysisStartedAt":null,"analysisCompletedAt":null,
             "terminalAt":null,"queuedFrames":1,"analyzingFrames":0,"sessionElapsedNanos":null,"closingDelayNanos":null,"sessionClass":"normal","captureToAnalysisNanos":null,"firstReceptionTickNanos":null,"terminalTickNanos":null}
            """;

    @Operation(summary = "세션 생성", description = "촬영 목표를 지정합니다. 값 생략 시 서버 설정을 사용합니다. 신규 세션은 보관 한도와 선택적 Admission Control의 적용을 받습니다.")
    @ApiResponses({
        @ApiResponse(responseCode = "201", description = "세션 생성 및 Location 헤더 반환",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = StreamingSession.Snapshot.class),
                examples = @ExampleObject(value = CREATED))),
        @ApiResponse(responseCode = "400", description = "잘못된 목표 또는 JSON",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = INVALID_REQUEST))),
        @ApiResponse(responseCode = "503", description = "보관 한도, 신규 세션 제한 또는 실험 중단",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = "{\"code\":\"ADMISSION_ACTIVE_SESSIONS\",\"message\":\"Active session limit reached\"}")))
    })
    ResponseEntity<StreamingSession.Snapshot> create(
            @io.swagger.v3.oas.annotations.parameters.RequestBody(content = @Content(mediaType = "application/json",
                schema = @Schema(implementation = CreateSession.class),
                examples = @ExampleObject(value = "{\"targetFps\":30,\"captureDurationMs\":7000}"))) CreateSession request,
            @Parameter(name = "X-Lab-Session-Class", in = io.swagger.v3.oas.annotations.enums.ParameterIn.HEADER,
                    description = "실험 세션 분류", schema = @Schema(allowableValues = {"normal", "delayed"},
                    defaultValue = "normal")) String sessionClass);

    @Operation(summary = "JPEG 프레임 전송", description = """
            JPEG와 헤더를 검증하고 같은 Sequence의 체크섬을 비교합니다. SYNC는 분석을 기다리며 비동기는 Queue 접수 시 202를 반환합니다.
            ACK의 received는 메타데이터 접수이며 frame.state가 SUCCEEDED일 때 분석 성공입니다. X-Frame-State 헤더에 같은 상태를 보냅니다.
            동일 JPEG 재전송은 기존 상태를 반환합니다. 최초 요청이 큐에 들어가기 전에는 RECEIVED 상태가 반환될 수 있습니다.
            Drop, 제한 대기 만료, 스풀 용량 초과는 실패 프레임으로 기록됩니다. Vision 재시도는 동일한 식별자와 체크섬을 사용합니다.
            """, requestBody = @io.swagger.v3.oas.annotations.parameters.RequestBody(required = true,
                content = @Content(mediaType = "image/jpeg", schema = @Schema(type = "string", format = "binary"))))
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "동기 분석 성공 또는 확정 상태의 중복 ACK",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = FrameAck.class),
                examples = @ExampleObject(value = SUCCESS))),
        @ApiResponse(responseCode = "202", description = "비동기 접수 또는 진행 중 중복 ACK",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = FrameAck.class),
                examples = @ExampleObject(value = QUEUED))),
        @ApiResponse(responseCode = "400", description = "잘못된 Sequence 또는 요청 헤더",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = INVALID_REQUEST))),
        @ApiResponse(responseCode = "404", description = "세션 없음",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = NOT_FOUND))),
        @ApiResponse(responseCode = "409", description = "체크섬 충돌, 실제 범위 밖 또는 전송 종료",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = "{\"code\":\"CHECKSUM_CONFLICT\",\"message\":\"Sequence already has a different checksum\"}"))),
        @ApiResponse(responseCode = "413", description = "JPEG 바이트 또는 픽셀 한도 초과",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = "{\"code\":\"JPEG_BYTE_LIMIT\",\"message\":\"JPEG byte limit exceeded\"}"))),
        @ApiResponse(responseCode = "415", description = "지원 미디어 타입은 image/jpeg",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = "{\"code\":\"UNSUPPORTED_MEDIA_TYPE\",\"message\":\"Request content type is not supported\"}"))),
        @ApiResponse(responseCode = "422", description = "JPEG 검증 또는 체크섬 검증 실패",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = "{\"code\":\"CHECKSUM_MISMATCH\",\"message\":\"Checksum does not match the JPEG\"}"))),
        @ApiResponse(responseCode = "429", description = "Drop, 제한 대기 만료 또는 스풀 용량·대기 한도",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = FrameAck.class),
                examples = @ExampleObject(value = DROP))),
        @ApiResponse(responseCode = "502", description = "동기 Vision 호출 실패",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = FrameAck.class),
                examples = @ExampleObject(value = VISION_ERROR))),
        @ApiResponse(responseCode = "503", description = "실험 중단, 스풀 저장 오류, Vision 한도 또는 인터럽트",
            content = @Content(mediaType = "application/json", schema = @Schema(oneOf = {FrameAck.class, ErrorResponse.class}),
                examples = {
                    @ExampleObject(name = "예약 뒤 중단", value = STOPPED),
                    @ExampleObject(name = "예약 전 중단", value = """
                        {"code":"EXPERIMENT_STOPPED","message":"Experiment is no longer accepting frames"}
                        """)
                })),
        @ApiResponse(responseCode = "504", description = "동기 Vision 호출 타임아웃",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = FrameAck.class),
                examples = @ExampleObject(value = VISION_TIMEOUT)))
    })
    ResponseEntity<FrameAck> upload(@Parameter(description = "세션 UUID", example = ID) UUID id,
            @Parameter(description = "1부터 시작하는 실제 생성 순번", example = "1") int sequence,
            @Parameter(description = "촬영 시각 (ISO-8601 Instant)", example = AT) String generatedAt,
            @Parameter(description = "JPEG SHA-256의 64자리 16진수", example = SHA) String checksum,
            @Parameter(hidden = true) HttpServletRequest request,
            @Parameter(hidden = true) HttpServletResponse response) throws IOException;

    @Operation(summary = "촬영 완료 보고", description = "실제 생성 수와 촬영 시각을 확정합니다. 동일한 보고는 다시 보낼 수 있습니다.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "촬영 완료 보고 접수",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = StreamingSession.Snapshot.class),
                examples = @ExampleObject(value = CAPTURED))),
        @ApiResponse(responseCode = "400", description = "잘못된 실제 생성 수 또는 시각",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = "{\"code\":\"INVALID_CAPTURE_REPORT\",\"message\":\"Invalid frame count or capture timestamps\"}"))),
        @ApiResponse(responseCode = "404", description = "세션 없음",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = NOT_FOUND))),
        @ApiResponse(responseCode = "409", description = "기존 보고 또는 수신 범위와 충돌",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = "{\"code\":\"CAPTURE_ALREADY_REPORTED\",\"message\":\"Capture report cannot change\"}")))
    })
    StreamingSession.Snapshot reportCapture(@Parameter(description = "세션 UUID", example = ID) UUID id,
            @io.swagger.v3.oas.annotations.parameters.RequestBody(required = true, content = @Content(mediaType = "application/json",
                schema = @Schema(implementation = StreamingSession.CaptureReport.class),
                examples = @ExampleObject(value = """
                    {"actualGeneratedFrames":1,"startedAt":"2026-01-01T00:00:00Z","completedAt":"2026-01-01T00:00:07Z"}
                    """))) StreamingSession.CaptureReport report);

    @Operation(summary = "전송 종료 보고", description = "촬영 보고 이후 신규 Sequence 접수를 닫습니다. 남은 작업을 처리하고 모든 실제 Sequence가 성공했을 때 세션을 완료합니다.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "전송 종료 보고 접수",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = StreamingSession.Snapshot.class),
                examples = @ExampleObject(value = SEALED))),
        @ApiResponse(responseCode = "404", description = "세션 없음",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = NOT_FOUND))),
        @ApiResponse(responseCode = "409", description = "촬영 보고 필요",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = "{\"code\":\"CAPTURE_NOT_REPORTED\",\"message\":\"Report capture before completing transmission\"}")))
    })
    StreamingSession.Snapshot completeTransmission(@Parameter(description = "세션 UUID", example = ID) UUID id);

    @Operation(summary = "세션 상태 조회", description = "촬영·전송·분석 상태와 시각, 작업 개수를 조회합니다.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "세션 상태",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = StreamingSession.Snapshot.class),
                examples = @ExampleObject(value = CREATED))),
        @ApiResponse(responseCode = "404", description = "세션 없음",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = NOT_FOUND)))
    })
    StreamingSession.Snapshot status(@Parameter(description = "세션 UUID", example = ID) UUID id);

    @Operation(summary = "세션 결과 조회", description = "실제 Sequence 기준 누락, 대기, 실패, 역순과 프레임별 결과를 조회합니다.")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "세션 정합성과 분석 결과",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = StreamingSession.Result.class),
                examples = @ExampleObject(value = "{\"session\":" + CREATED + """
                    ,"missingSequences":[],"pendingSequences":[],"failedSequences":[],"outOfOrderSequences":[],"frames":[]}
                    """))),
        @ApiResponse(responseCode = "404", description = "세션 없음",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = NOT_FOUND)))
    })
    StreamingSession.Result result(@Parameter(description = "세션 UUID", example = ID) UUID id);

    @Operation(summary = "세션 정리", description = "대기 중이거나 분석 중인 프레임이 없는 세션을 메모리에서 제거합니다.")
    @ApiResponses({
        @ApiResponse(responseCode = "204", description = "세션 삭제, 응답 본문 없음", content = @Content),
        @ApiResponse(responseCode = "404", description = "세션 없음",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = NOT_FOUND))),
        @ApiResponse(responseCode = "409", description = "접수 또는 분석 작업 진행 중",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = ErrorResponse.class),
                examples = @ExampleObject(value = "{\"code\":\"ANALYSIS_IN_PROGRESS\",\"message\":\"Wait for in-flight analysis to finish\"}")))
    })
    ResponseEntity<Void> delete(@Parameter(description = "세션 UUID", example = ID) UUID id);

    @Operation(summary = "처리 자원 상태 조회", description = "전략, Queue·Worker·스풀 사용량과 안전 중단 여부를 조회합니다. ABORTED는 중단된 실험을 뜻합니다.")
    @ApiResponse(responseCode = "200", description = "전략과 자원 스냅샷",
        content = @Content(mediaType = "application/json", schema = @Schema(implementation = ProcessingStatus.class),
            examples = @ExampleObject(value = """
                {"strategy":"ASYNC_SESSION_FAIR","state":"ABORTED","stopReason":"HEAP_LIMIT","queuedFrames":0,
                 "queueHighWater":40,"memoryFrames":0,"queueBytes":0,"queueBytesHighWater":1600000,
                 "activeWorkers":0,"diskFiles":0,"diskBytes":0}
                """)))
    ProcessingStatus processing();
}
