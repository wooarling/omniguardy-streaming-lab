package com.omniguardy.streaminglab.monitoring;

import static org.assertj.core.api.Assertions.assertThat;

import com.omniguardy.streaminglab.frame.model.FrameMetadata;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class SessionMetricsTest {

    @Test
    void recordsObservedTimesAndTerminalOutcomeOnceWithFiniteGroupTags() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        var ticks = new AtomicLong(100);
        var registry = new SimpleMeterRegistry();
        try {
            var metrics = new SessionMetrics(registry);
            var session = new StreamingSession(id, 30, Duration.ofSeconds(7), 100,
                    Clock.fixed(now, ZoneOffset.UTC), ticks::get, SessionMetrics.Group.DELAYED, metrics);
            ticks.set(110);
            session.receive(new FrameMetadata(id, 1, now.minusSeconds(3600), 1, "digest"));
            ticks.set(120);
            session.queue(1, "MEMORY");
            ticks.set(130);
            var capture = new StreamingSession.CaptureReport(1, now, now);
            session.reportCapture(capture);
            ticks.set(140);
            session.completeTransmission();
            ticks.set(150);
            session.markDispatched(1);
            session.startAnalysis(1);
            ticks.set(175);
            var frame = session.finishAnalysis(1, null, 20L);
            session.reportCapture(capture);
            var terminal = session.completeTransmission();

            assertThat(frame.serverElapsedNanos()).isEqualTo(65L);
            assertThat(frame.queueWaitNanos()).isEqualTo(30L);
            assertThat(terminal.captureToAnalysisNanos()).isEqualTo(45L);
            assertThat(terminal.sessionElapsedNanos()).isEqualTo(75L);
            assertThat(terminal.closingDelayNanos()).isEqualTo(35L);
            assertThat(terminal.sessionClass()).isEqualTo("delayed");
            assertThat(registry.get("lab.session.terminal").tags("group", "delayed", "outcome", "complete")
                    .counter().count()).isEqualTo(1);
            assertThat(registry.get("lab.frame.end.to.end").tags("group", "delayed", "outcome", "success")
                    .timer().totalTime(TimeUnit.NANOSECONDS)).isEqualTo(65);
            assertThat(registry.getMeters()).allSatisfy(meter -> {
                assertThat(meter.getId().getTag("group")).isEqualTo("delayed");
                assertThat(meter.getId().getTag("sessionId")).isNull();
            });
        } finally {
            registry.close();
        }
    }

    @Test
    void separatesIncompleteNormalSessionsFromSuccessfulDelayedSessions() {
        Instant now = Instant.EPOCH;
        var registry = new SimpleMeterRegistry();
        try {
            var session = new StreamingSession(UUID.randomUUID(), 30, Duration.ofSeconds(7), 100,
                    Clock.fixed(now, ZoneOffset.UTC), System::nanoTime, SessionMetrics.Group.NORMAL,
                    new SessionMetrics(registry));
            session.reportCapture(new StreamingSession.CaptureReport(1, now, now));
            assertThat(session.completeTransmission().state()).isEqualTo(StreamingSession.State.INCOMPLETE);
            assertThat(registry.get("lab.session.terminal").tags("group", "normal", "outcome", "incomplete")
                    .counter().count()).isEqualTo(1);
        } finally {
            registry.close();
        }
    }
}
