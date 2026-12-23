package com.omniguardy.streaminglab.session.repository;

import com.omniguardy.streaminglab.config.LabProperties;
import com.omniguardy.streaminglab.exception.LabException;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import com.omniguardy.streaminglab.monitoring.SessionMetrics;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Repository;

@Repository
public class InMemorySessionRepository {

    private final ConcurrentHashMap<UUID, StreamingSession> sessions = new ConcurrentHashMap<>();
    private final Semaphore slots;
    private final Clock clock;
    private final LabProperties properties;

    private final SessionMetrics metrics;

    public InMemorySessionRepository(Clock clock, LabProperties properties) {
        this(clock, properties, null);
    }

    @Autowired
    public InMemorySessionRepository(Clock clock, LabProperties properties, SessionMetrics metrics) {
        this.metrics = metrics;
        this.clock = clock;
        this.properties = properties;
        this.slots = new Semaphore(properties.sessions().maxSessions());
    }

    public StreamingSession create(int fps, Duration duration) {
        return create(fps, duration, SessionMetrics.Group.NORMAL);
    }

    public StreamingSession create(int fps, Duration duration, SessionMetrics.Group group) {
        if (!slots.tryAcquire()) {
            throw new LabException(HttpStatus.SERVICE_UNAVAILABLE, "SESSION_LIMIT", "Session storage limit reached");
        }
        UUID id;
        StreamingSession session;
        do {
            id = UUID.randomUUID();
            session = new StreamingSession(id, fps, duration, properties.capture().maxFrames(), clock, System::nanoTime, group, metrics);
        } while (sessions.putIfAbsent(id, session) != null);
        return session;
    }

    public synchronized StreamingSession admit(int fps, Duration duration, int activeLimit, Supplier<String> pressure, SessionMetrics.Group group) {
        // 신규 생성끼리만 직렬화한다. 프레임 접수와 Vision 처리에는 저장소 락을 사용하지 않는다.
        if (activeCount() >= activeLimit) {
            throw new LabException(HttpStatus.SERVICE_UNAVAILABLE, "ADMISSION_ACTIVE_SESSIONS", "Active session limit reached");
        }
        String reason = pressure.get();
        if (reason != null) {
            throw new LabException(HttpStatus.SERVICE_UNAVAILABLE, reason, "New session rejected by resource limits");
        }
        return create(fps, duration, group);
    }

    public long activeCount() {
        return sessions.values().stream().filter(StreamingSession::isActive).count();
    }

    public StreamingSession get(UUID id) {
        StreamingSession session = sessions.get(id);
        if (session == null) {
            throw StreamingSession.unknownSession();
        }
        return session;
    }

    public void delete(UUID id) {
        StreamingSession session = get(id);
        session.closeForDeletion();
        remove(id, session);
    }

    public void cleanExpired() {
        Instant now = clock.instant();
        sessions.forEach((id, session) -> {
            if (session.closeIfExpired(now, properties.sessions().terminalRetention(), properties.sessions().idleRetention())) {
                remove(id, session);
            }
        });
    }

    private void remove(UUID id, StreamingSession session) {
        if (sessions.remove(id, session)) {
            slots.release();
        }
    }
}
