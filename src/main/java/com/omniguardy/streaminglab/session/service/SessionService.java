package com.omniguardy.streaminglab.session.service;

import com.omniguardy.streaminglab.config.LabProperties;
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

    public SessionService(InMemorySessionRepository sessions, LabProperties properties) {
        this.sessions = sessions;
        this.defaults = properties.capture();
    }

    public StreamingSession.Snapshot create(Integer fps, Long captureDurationMs) {
        int targetFps = fps == null ? defaults.targetFps() : fps;
        Duration duration = captureDurationMs == null ? defaults.captureDuration() : Duration.ofMillis(captureDurationMs);
        if (targetFps < 1 || duration.isZero() || duration.isNegative()
                || duration.compareTo(Duration.ofSeconds(defaults.maxFrames()).dividedBy(targetFps)) > 0) {
            throw new LabException(HttpStatus.BAD_REQUEST, "INVALID_TARGET", "Capture target is outside configured limits");
        }
        return sessions.create(targetFps, duration).snapshot();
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
