package com.omniguardy.streaminglab.api.controller;

import com.omniguardy.streaminglab.api.docs.StreamingControllerDocs;
import com.omniguardy.streaminglab.api.dto.FrameAck;
import com.omniguardy.streaminglab.api.dto.StreamingRequests.CreateSession;
import com.omniguardy.streaminglab.config.LabProperties;
import com.omniguardy.streaminglab.config.ProcessingProperties;
import com.omniguardy.streaminglab.exception.LabException;
import com.omniguardy.streaminglab.frame.model.FrameMetadata;
import com.omniguardy.streaminglab.frame.model.JpegValidator;
import com.omniguardy.streaminglab.frame.processing.FrameProcessor;
import com.omniguardy.streaminglab.frame.processing.ProcessingStatus;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import com.omniguardy.streaminglab.session.service.SessionService;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import com.omniguardy.streaminglab.monitoring.SessionMetrics;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(StreamingController.SESSIONS)
public class StreamingController implements StreamingControllerDocs {

    static final String SESSIONS = "/api/sessions";
    private final SessionService sessions;
    private final FrameProcessor processor;
    private final LabProperties.Capture limits;
    private final MeterRegistry registry;
    private final Timer frameRequests;
    private final ProcessingProperties.AckLoss ackLoss;

    public StreamingController(SessionService sessions, FrameProcessor processor, LabProperties properties,
                               ProcessingProperties processing, MeterRegistry registry) {
        this.sessions = sessions;
        this.processor = processor;
        this.limits = properties.capture();
        this.registry = registry;
        this.ackLoss = processing.ackLoss();
        this.frameRequests = registry.timer("lab.streaming.frame.request");
    }

    @PostMapping
    @Override
    public ResponseEntity<StreamingSession.Snapshot> create(@RequestBody(required = false) CreateSession request,
            @RequestHeader(value = "X-Lab-Session-Class", defaultValue = "normal") String sessionClass) {
        CreateSession target = request == null ? new CreateSession(null, null) : request;
        var group = switch (sessionClass) {
            case "normal" -> SessionMetrics.Group.NORMAL;
            case "delayed" -> SessionMetrics.Group.DELAYED;
            default -> throw new LabException(HttpStatus.BAD_REQUEST, "INVALID_SESSION_CLASS", "Expected normal or delayed");
        };
        StreamingSession.Snapshot snapshot = sessions.create(target.targetFps(), target.captureDurationMs(), group);
        return ResponseEntity.created(URI.create(SESSIONS + "/" + snapshot.sessionId())).body(snapshot);
    }

    @PutMapping(path = "/{id}/frames/{sequence}", consumes = "image/jpeg")
    @Override
    public ResponseEntity<FrameAck> upload(@PathVariable UUID id, @PathVariable int sequence,
                                    @RequestHeader("X-Frame-Generated-At") String generatedAt,
                                    @RequestHeader("X-Frame-Sha256") String checksum,
                                    HttpServletRequest request, HttpServletResponse response) throws IOException {
        Timer.Sample timing = Timer.start(registry);
        try {
            StreamingSession session = sessions.get(id);
            if (sequence < 1 || sequence > limits.maxFrames()) {
                throw new LabException(HttpStatus.BAD_REQUEST, "INVALID_SEQUENCE", "Sequence is outside the configured range");
            }
            if (!checksum.matches("[0-9a-fA-F]{64}")) {
                throw new LabException(HttpStatus.BAD_REQUEST, "INVALID_CHECKSUM", "Expected a 64-digit SHA-256 hex digest");
            }
            Instant generated;
            try {
                generated = Instant.parse(generatedAt);
            } catch (DateTimeParseException ex) {
                throw new LabException(HttpStatus.BAD_REQUEST, "INVALID_GENERATED_AT", "Expected an ISO-8601 instant");
            }
            // 안전 중단 뒤 신규 입력은 JPEG 버퍼 할당 전에 거절한다. 기존 프레임의 ACK 재조회는 검증 후 처리한다.
            if (!processor.acceptingFrames() && !session.hasFrame(sequence)) {
                throw new LabException(HttpStatus.SERVICE_UNAVAILABLE, "EXPERIMENT_STOPPED", "Experiment is no longer accepting frames");
            }
            byte[] jpeg = readJpeg(request);
            String sha256 = JpegValidator.validate(jpeg, checksum, limits.maxJpegPixels());
            var reception = reserve(session, new FrameMetadata(id, sequence, generated, jpeg.length, sha256));
            if (reception.duplicate()) {
                registry.counter("lab.frame.duplicate").increment();
                HttpStatus status = switch (reception.frame().state()) {
                    case RECEIVED, QUEUED, PROCESSING -> HttpStatus.ACCEPTED;
                    case SUCCEEDED, FAILED -> HttpStatus.OK;
                };
                return ack(status, new FrameAck(true, true, reception.frame()));
            }
            FrameProcessor.ProcessingResponse result = processor.process(session, reception.frame(), jpeg);
            if (result.responseStatus().is2xxSuccessful() && ackLoss.matches(id, sequence)) {
                // 접수 기록은 유지하고 의도적으로 짧은 본문으로 연결을 닫아 ACK 유실을 모사한다.
                response.setStatus(result.responseStatus().value());
                response.setHeader("Connection", "close");
                response.setContentLength(1);
                registry.counter("lab.frame.ack.lost").increment();
                response.flushBuffer();
                return null;
            }
            return ack(result.responseStatus(), new FrameAck(true, false, result.frame()));
        } finally {
            timing.stop(frameRequests);
        }
    }

    @PutMapping("/{id}/capture-completion")
    @Override
    public StreamingSession.Snapshot reportCapture(@PathVariable UUID id, @RequestBody StreamingSession.CaptureReport report) {
        return sessions.get(id).reportCapture(report);
    }

    @PutMapping("/{id}/transmission-completion")
    @Override
    public StreamingSession.Snapshot completeTransmission(@PathVariable UUID id) {
        return sessions.get(id).completeTransmission();
    }

    @GetMapping("/{id}")
    @Override
    public StreamingSession.Snapshot status(@PathVariable UUID id) {
        return sessions.get(id).snapshot();
    }

    @GetMapping("/{id}/result")
    @Override
    public StreamingSession.Result result(@PathVariable UUID id) {
        return sessions.get(id).result();
    }

    @DeleteMapping("/{id}")
    @Override
    public ResponseEntity<Void> delete(@PathVariable UUID id) {
        sessions.delete(id);
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/processing")
    @Override
    public ProcessingStatus processing() {
        return processor.status();
    }

    private StreamingSession.Reception reserve(StreamingSession session, FrameMetadata metadata) {
        try {
            return session.receive(metadata);
        } catch (LabException ex) {
            if ("CHECKSUM_CONFLICT".equals(ex.code())) {
                registry.counter("lab.frame.checksum.conflict").increment();
            }
            throw ex;
        }
    }

    private ResponseEntity<FrameAck> ack(HttpStatus status, FrameAck body) {
        return ResponseEntity.status(status).header("X-Frame-State", body.frame().state().name()).body(body);
    }

    private byte[] readJpeg(HttpServletRequest request) {
        long contentLength = request.getContentLengthLong();
        if (contentLength > limits.maxJpegBytes()) {
            throw tooLarge();
        }
        try {
            if (limits.jpegReadMode() == LabProperties.JpegReadMode.OPTIMIZED && contentLength != -1) {
                if (contentLength < 0) {
                    throw readError();
                }
                return readExactJpeg(request.getInputStream(), (int) contentLength);
            }
            byte[] bytes = request.getInputStream().readNBytes(limits.maxJpegBytes() + 1);
            if (bytes.length > limits.maxJpegBytes()) {
                throw tooLarge();
            }
            return bytes;
        } catch (IOException ex) {
            throw readError();
        }
    }

    private byte[] readExactJpeg(InputStream body, int length) throws IOException {
        byte[] jpeg = new byte[length];
        int offset = 0;
        while (offset < length) {
            int count = body.read(jpeg, offset, length - offset);
            if (count < 0) {
                throw readError();
            }
            if (count == 0) {
                int value = body.read();
                if (value < 0) {
                    throw readError();
                }
                jpeg[offset++] = (byte) value;
            } else {
                offset += count;
            }
        }
        // ServletInputStream은 현재 요청 본문의 범위까지만 노출한다.
        if (body.read() != -1) {
            throw length == limits.maxJpegBytes() ? tooLarge() : readError();
        }
        return jpeg;
    }

    private LabException readError() {
        return new LabException(HttpStatus.BAD_REQUEST, "JPEG_READ_ERROR", "Could not read the JPEG body");
    }

    private LabException tooLarge() {
        return new LabException(HttpStatus.PAYLOAD_TOO_LARGE, "JPEG_BYTE_LIMIT", "JPEG byte limit exceeded");
    }
}
