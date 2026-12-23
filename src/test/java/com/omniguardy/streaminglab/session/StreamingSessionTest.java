package com.omniguardy.streaminglab.session;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.omniguardy.streaminglab.config.LabProperties;
import com.omniguardy.streaminglab.frame.model.FrameMetadata;
import com.omniguardy.streaminglab.frame.model.FrameRecord;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import com.omniguardy.streaminglab.session.repository.InMemorySessionRepository;
import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class StreamingSessionTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);

    @Test
    void completesOnlyAfterEveryActualSequenceSucceedsAndTransmissionCloses() {
        var session = session(UUID.randomUUID());
        var id = session.snapshot().sessionId();
        assertThat(session.snapshot().targetFrames()).isEqualTo(210);
        assertThat(session.snapshot().actualGeneratedFrames()).isNull();
        accept(session, id, 2);
        var capture = session.reportCapture(report(2));
        assertThat(capture.captureState()).isEqualTo(StreamingSession.CaptureState.COMPLETE);
        assertThat(capture.analysisState()).isEqualTo(StreamingSession.AnalysisState.AWAITING_FRAMES);
        assertThat(session.result().missingSequences()).containsExactly(1);
        session.receive(frame(id, 1, "a"));
        session.startAnalysis(1);
        assertThat(session.completeTransmission().state()).isEqualTo(StreamingSession.State.FINALIZING);
        assertThat(session.result().pendingSequences()).containsExactly(1);
        session.finishAnalysis(1, null, 10L);
        var result = session.result();
        assertThat(result.session().state()).isEqualTo(StreamingSession.State.COMPLETE);
        assertThat(result.session().analysisCompletedAt()).isEqualTo(NOW);
        assertThat(result.outOfOrderSequences()).containsExactly(1);
    }

    @Test
    void reportsMissingAndFailedFramesWithoutDeclaringSuccess() {
        var session = session(UUID.randomUUID());
        var id = session.snapshot().sessionId();
        assertThatThrownBy(session::completeTransmission).hasMessageContaining("Report capture");
        session.receive(frame(id, 2, "a"));
        session.startAnalysis(2);
        session.finishAnalysis(2, "VISION_TIMEOUT", 200L);
        assertThatThrownBy(() -> session.reportCapture(report(1))).hasMessageContaining("lower");
        session.reportCapture(report(3));
        session.completeTransmission();
        var result = session.result();
        assertThat(result.session().state()).isEqualTo(StreamingSession.State.INCOMPLETE);
        assertThat(result.failedSequences()).containsExactly(2);
        assertThat(result.missingSequences()).containsExactly(1, 3);
        assertThatThrownBy(() -> session.receive(frame(id, 1, "a"))).hasMessageContaining("already completed");
        assertThat(session.receive(frame(id, 2, "a")).frame().state()).isEqualTo(FrameRecord.State.FAILED);
        assertThatThrownBy(() -> session.receive(frame(id, 2, "b"))).hasMessageContaining("different checksum");
        assertThat(session.snapshot().checksumConflicts()).isEqualTo(1);
    }

    @Test
    void concurrentDuplicateAndIndependentSessionsReserveOnce() throws Exception {
        var first = session(UUID.randomUUID());
        var second = session(UUID.randomUUID());
        var ready = new CountDownLatch(3);
        var start = new CountDownLatch(1);
        try (var workers = Executors.newFixedThreadPool(3)) {
            FrameMetadata metadata = frame(first.snapshot().sessionId(), 1, "a");
            var a = workers.submit(() -> {
                ready.countDown();
                start.await();
                return first.receive(metadata);
            });
            var b = workers.submit(() -> {
                ready.countDown();
                start.await();
                return first.receive(metadata);
            });
            var c = workers.submit(() -> {
                ready.countDown();
                start.await();
                accept(second, second.snapshot().sessionId(), 1);
                second.reportCapture(report(1));
                return second.completeTransmission();
            });
            boolean allReady = ready.await(5, TimeUnit.SECONDS);
            start.countDown();
            assertThat(allReady).isTrue();
            assertThat(a.get(5, TimeUnit.SECONDS).duplicate()).isNotEqualTo(b.get(5, TimeUnit.SECONDS).duplicate());
            assertThat(c.get(5, TimeUnit.SECONDS).state()).isEqualTo(StreamingSession.State.COMPLETE);
            assertThat(first.snapshot().processingFrames()).isEqualTo(1);
        }
    }

    @Test
    void cleanupProtectsInFlightAndReclaimsTerminalAndIdleSlots() {
        var time = new MutableClock();
        var properties = new LabProperties("sync", new LabProperties.Capture(30, Duration.ofSeconds(7), 1000, 1024, 100),
                new LabProperties.Vision(URI.create("http://localhost"), Duration.ofSeconds(1), Duration.ofSeconds(1), 1),
                new LabProperties.Sessions(2, Duration.ofSeconds(10), Duration.ofSeconds(20), Duration.ofSeconds(1)));
        var repository = new InMemorySessionRepository(time, properties);
        var working = repository.create(1, Duration.ofSeconds(1));
        var idleId = repository.create(1, Duration.ofSeconds(1)).snapshot().sessionId();
        var workId = working.snapshot().sessionId();
        working.receive(frame(workId, 1, "a"));
        assertThatThrownBy(() -> repository.delete(workId)).hasMessageContaining("in-flight");
        assertThatThrownBy(() -> repository.create(1, Duration.ofSeconds(1))).hasMessageContaining("limit");
        time.now = NOW.plusSeconds(21);
        repository.cleanExpired();
        assertThatThrownBy(() -> repository.get(idleId)).hasMessageContaining("does not exist");
        assertThat(repository.get(workId)).isSameAs(working);
        working.finishAnalysis(1, "FAILED", null);
        working.reportCapture(report(1));
        working.completeTransmission();
        time.now = NOW.plusSeconds(31);
        repository.cleanExpired();
        assertThatThrownBy(() -> repository.get(workId)).hasMessageContaining("does not exist");
        var replacement = repository.create(1, Duration.ofSeconds(1)).snapshot().sessionId();
        repository.delete(replacement);
        assertThatThrownBy(() -> repository.get(replacement)).hasMessageContaining("does not exist");
    }

    private StreamingSession session(UUID id) {
        return new StreamingSession(id, 30, Duration.ofSeconds(7), 1000, clock);
    }

    private static StreamingSession.CaptureReport report(int count) {
        return new StreamingSession.CaptureReport(count, NOW, NOW.plusSeconds(7));
    }

    private static FrameMetadata frame(UUID id, int sequence, String checksum) {
        return new FrameMetadata(id, sequence, NOW, 100, checksum);
    }

    private static void accept(StreamingSession session, UUID id, int sequence) {
        session.receive(frame(id, sequence, "a"));
        session.startAnalysis(sequence);
        session.finishAnalysis(sequence, null, 10L);
    }

    private static final class MutableClock extends Clock {
        Instant now = NOW;
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return Clock.fixed(now, zone); }
        @Override public Instant instant() { return now; }
    }
}
