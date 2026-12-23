package com.omniguardy.streaminglab.session.service;

import com.omniguardy.streaminglab.config.LabProperties;
import com.omniguardy.streaminglab.config.ProcessingProperties;
import com.omniguardy.streaminglab.frame.processing.FrameProcessor;
import com.omniguardy.streaminglab.frame.processing.async.AsyncFrameProcessor;
import io.micrometer.core.instrument.MeterRegistry;
import com.omniguardy.streaminglab.monitoring.SessionMetrics;
import com.omniguardy.streaminglab.exception.LabException;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import com.omniguardy.streaminglab.session.repository.InMemorySessionRepository;
import java.time.Duration;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class SessionService {

    private final InMemorySessionRepository sessions;
    private final LabProperties.Capture defaults;

    private final ProcessingProperties.Admission admission;
    private final FrameProcessor processor;
    private final MeterRegistry meters;

    public SessionService(InMemorySessionRepository sessions, LabProperties properties, ProcessingProperties settings,
                          FrameProcessor processor, MeterRegistry meters) {
        this.sessions = sessions;
        this.defaults = properties.capture();
        this.admission = settings.admission();
        this.processor = processor;
        this.meters = meters;
        meters.gauge("lab.session.active", sessions, InMemorySessionRepository::activeCount);
    }

    public StreamingSession.Snapshot create(Integer fps, Long captureDurationMs, SessionMetrics.Group group) {
        int targetFps = fps == null ? defaults.targetFps() : fps;
        Duration duration = captureDurationMs == null ? defaults.captureDuration() : Duration.ofMillis(captureDurationMs);
        if (targetFps < 1 || duration.isZero() || duration.isNegative()
                || duration.compareTo(Duration.ofSeconds(defaults.maxFrames()).dividedBy(targetFps)) > 0) {
            throw new LabException(HttpStatus.BAD_REQUEST, "INVALID_TARGET", "Capture target is outside configured limits");
        }
        try {
            requireRunning();
            var session = admission.enabled()
                    ? sessions.admit(targetFps, duration, admission.maxActiveSessions(), this::pressure, group)
                    : sessions.create(targetFps, duration, group);
            processor.startExperiment();
            var snapshot = session.snapshot();
            try {
                requireRunning();
            } catch (LabException ex) {
                sessions.delete(snapshot.sessionId());
                throw ex;
            }
            meters.counter("lab.session.created").increment();
            return snapshot;
        } catch (LabException ex) {
            meters.counter("lab.session.rejected", "reason", ex.code()).increment();
            throw ex;
        }
    }

    private void requireRunning() {
        String state = processor.status().state();
        if ("ABORTED".equals(state) || "STOPPED".equals(state)) {
            throw new LabException(HttpStatus.SERVICE_UNAVAILABLE, "EXPERIMENT_STOPPED", "Experiment is no longer accepting sessions");
        }
    }

    private String pressure() {
        var current = processor.status();
        if (current.queuedFrames() >= admission.maxQueuedFrames() || current.queueBytes() >= admission.maxQueuedBytes()) {
            return "ADMISSION_QUEUE";
        }
        if (current.diskFiles() >= admission.maxDiskFiles() || current.diskBytes() >= admission.maxDiskBytes()) {
            return "ADMISSION_DISK";
        }
        if (AsyncFrameProcessor.heapPercent() >= admission.maxHeapPercent()) {
            return "ADMISSION_HEAP";
        }
        return null;
    }

    public StreamingSession get(UUID id) {
        return sessions.get(id);
    }

    public void delete(UUID id) {
        sessions.delete(id);
    }

    @Scheduled(fixedDelayString = "${lab.sessions.cleanup-interval}")
    void cleanExpired() {
        sessions.cleanExpired();
    }
}
