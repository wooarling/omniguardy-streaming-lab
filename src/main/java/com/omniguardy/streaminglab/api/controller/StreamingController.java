package com.omniguardy.streaminglab.api.controller;

import com.omniguardy.streaminglab.api.dto.FrameAck;
import com.omniguardy.streaminglab.api.dto.StreamingRequests.CreateSession;
import com.omniguardy.streaminglab.config.LabProperties;
import com.omniguardy.streaminglab.exception.LabException;
import com.omniguardy.streaminglab.frame.model.FrameMetadata;
import com.omniguardy.streaminglab.frame.model.JpegValidator;
import com.omniguardy.streaminglab.frame.processing.FrameProcessor;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import com.omniguardy.streaminglab.session.service.SessionService;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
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
public class StreamingController {

    static final String SESSIONS = "/api/sessions";
    private final SessionService sessions;
    private final FrameProcessor processor;
    private final LabProperties.Capture limits;
    private final MeterRegistry registry;
    private final Timer frameRequests;

    public StreamingController(SessionService sessions, FrameProcessor processor, LabProperties properties,
                               MeterRegistry registry) {
        this.sessions = sessions;
        this.processor = processor;
        this.limits = properties.capture();
        this.registry = registry;
        this.frameRequests = registry.timer("lab.streaming.frame.request");
    }

    @PostMapping
    ResponseEntity<StreamingSession.Snapshot> create(@RequestBody(required = false) CreateSession request) {
        CreateSession target = request == null ? new CreateSession(null, null) : request;
        StreamingSession.Snapshot snapshot = sessions.create(target.targetFps(), target.captureDurationMs());
        return ResponseEntity.created(URI.create(SESSIONS + "/" + snapshot.sessionId())).body(snapshot);
    }

    @PutMapping(path = "/{id}/frames/{sequence}", consumes = "image/jpeg")
    ResponseEntity<FrameAck> upload(@PathVariable UUID id, @PathVariable int sequence,
                                    @RequestHeader("X-Frame-Generated-At") String generatedAt,
                                    @RequestHeader("X-Frame-Sha256") String checksum,
                                    HttpServletRequest request) {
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
            byte[] jpeg = readJpeg(request);
            String sha256 = JpegValidator.validate(jpeg, checksum, limits.maxJpegPixels());
            var reception = session.receive(new FrameMetadata(id, sequence, generated, jpeg.length, sha256));
            if (reception.duplicate()) {
                HttpStatus status = switch (reception.frame().state()) {
                    case RECEIVED, PROCESSING -> HttpStatus.ACCEPTED;
                    case SUCCEEDED, FAILED -> HttpStatus.OK;
                };
                return ResponseEntity.status(status).body(new FrameAck(true, true, reception.frame()));
            }
            FrameProcessor.ProcessingResponse result = processor.process(session, reception.frame(), jpeg);
            return ResponseEntity.status(result.responseStatus()).body(new FrameAck(true, false, result.frame()));
        } finally {
            timing.stop(frameRequests);
        }
    }

    @PutMapping("/{id}/capture-completion")
    StreamingSession.Snapshot reportCapture(@PathVariable UUID id, @RequestBody StreamingSession.CaptureReport report) {
        return sessions.get(id).reportCapture(report);
    }

    @PutMapping("/{id}/transmission-completion")
    StreamingSession.Snapshot completeTransmission(@PathVariable UUID id) {
        return sessions.get(id).completeTransmission();
    }

    @GetMapping("/{id}")
    StreamingSession.Snapshot status(@PathVariable UUID id) {
        return sessions.get(id).snapshot();
    }

    @GetMapping("/{id}/result")
    StreamingSession.Result result(@PathVariable UUID id) {
        return sessions.get(id).result();
    }

    @DeleteMapping("/{id}")
    ResponseEntity<Void> delete(@PathVariable UUID id) {
        sessions.delete(id);
        return ResponseEntity.noContent().build();
    }

    private byte[] readJpeg(HttpServletRequest request) {
        if (request.getContentLengthLong() > limits.maxJpegBytes()) {
            throw tooLarge();
        }
        try {
            byte[] bytes = request.getInputStream().readNBytes(limits.maxJpegBytes() + 1);
            if (bytes.length > limits.maxJpegBytes()) {
                throw tooLarge();
            }
            return bytes;
        } catch (IOException ex) {
            throw new LabException(HttpStatus.BAD_REQUEST, "JPEG_READ_ERROR", "Could not read the JPEG body");
        }
    }

    private LabException tooLarge() {
        return new LabException(HttpStatus.PAYLOAD_TOO_LARGE, "JPEG_BYTE_LIMIT", "JPEG byte limit exceeded");
    }
}
