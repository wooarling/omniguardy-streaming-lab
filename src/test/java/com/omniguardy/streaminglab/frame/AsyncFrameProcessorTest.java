package com.omniguardy.streaminglab.frame;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.omniguardy.streaminglab.config.ProcessingProperties;
import com.omniguardy.streaminglab.config.ProcessingProperties.Policy;
import com.omniguardy.streaminglab.config.ProcessingProperties.Strategy;
import com.omniguardy.streaminglab.frame.model.FrameMetadata;
import com.omniguardy.streaminglab.frame.model.FrameRecord;
import com.omniguardy.streaminglab.frame.model.JpegValidator;
import com.omniguardy.streaminglab.frame.processing.FrameProcessor;
import com.omniguardy.streaminglab.frame.processing.async.AsyncFrameProcessor;
import com.omniguardy.streaminglab.frame.processing.backpressure.DiskSpool;
import com.omniguardy.streaminglab.frame.processing.scheduling.FrameScheduler;
import com.omniguardy.streaminglab.frame.processing.sync.SynchronousFrameProcessor;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.http.HttpStatus;

class AsyncFrameProcessorTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final byte[] JPEG = {1, 2, 3, 4};

    @TempDir Path temp;

    @ParameterizedTest
    @EnumSource(Policy.class)
    void boundedSaturationAppliesPolicyAndPreventsPrematureCompletion(Policy policy) throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var drained = new CountDownLatch(policy == Policy.DISK_SPOOLING ? 3 : 2);
        var analysis = mock(SynchronousFrameProcessor.class);
        when(analysis.process(any(), any(), any())).thenAnswer(call -> {
            StreamingSession session = call.getArgument(0);
            FrameRecord frame = call.getArgument(1);
            int seq = frame.metadata().sequence();
            session.startAnalysis(seq);
            entered.countDown();
            try {
                release.await();
                return new FrameProcessor.ProcessingResponse(session.finishAnalysis(seq, null, 1L), HttpStatus.OK);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return new FrameProcessor.ProcessingResponse(session.finishAnalysis(seq, "INTERRUPTED", null),
                        HttpStatus.SERVICE_UNAVAILABLE);
            } finally {
                drained.countDown();
            }
        });
        var meters = new SimpleMeterRegistry();
        try (var async = new AsyncFrameProcessor(Strategy.ASYNC_BOUNDED, settings(policy, 1, 1, 10),
                1, analysis, meters, () -> true)) {
            var session = session();
            try {
                assertThat(async.process(session, reserve(session, 1), JPEG).responseStatus()).isEqualTo(HttpStatus.ACCEPTED);
                assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(async.process(session, reserve(session, 2), JPEG).frame().state()).isEqualTo(FrameRecord.State.QUEUED);
                assertThat(meters.get("lab.queue.frames").gauge().value()).isEqualTo(1);
                assertThat(meters.get("lab.queue.jpeg.bytes").gauge().value()).isEqualTo(JPEG.length);
                assertThat(meters.get("lab.worker.active").gauge().value()).isEqualTo(1);
                var third = async.process(session, reserve(session, 3), JPEG);
                switch (policy) {
                    case DROP -> assertThat(third.frame().failure()).isEqualTo("QUEUE_DROPPED");
                    case BLOCKING -> {
                        assertThat(third.frame().failure()).isEqualTo("QUEUE_BLOCK_TIMEOUT");
                        assertThat(meters.get("lab.queue.block.wait").timer().count()).isEqualTo(1);
                    }
                    case DISK_SPOOLING -> {
                        assertThat(third.frame().queueMedium()).isEqualTo("DISK");
                        assertThat(async.status().diskFiles()).isEqualTo(1);
                        try (var files = Files.walk(temp)) {
                            assertThat(files.anyMatch(file -> file.toString().endsWith(".jpg"))).isTrue();
                        }
                    }
                }
                assertThat(meters.get("lab.queue.events").tag("outcome", "saturated").counter().count()).isEqualTo(1);
                session.reportCapture(new StreamingSession.CaptureReport(3, NOW, NOW));
                assertThat(session.completeTransmission().state()).isEqualTo(StreamingSession.State.FINALIZING);
            } finally {
                release.countDown();
            }
            assertThat(drained.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(session.snapshot().state()).isEqualTo(policy == Policy.DISK_SPOOLING
                    ? StreamingSession.State.COMPLETE : StreamingSession.State.INCOMPLETE);
        } finally {
            meters.close();
        }
        try (var files = Files.walk(temp)) {
            assertThat(files.noneMatch(file -> file.toString().endsWith(".jpg")
                    || file.getFileName().toString().startsWith("session-"))).isTrue();
        }
    }

    @Test
    void unboundedIgnoresConfiguredMemoryQueueAndSafetyDrainsIt() throws Exception {
        var entered = new CountDownLatch(1);
        var analysis = mock(SynchronousFrameProcessor.class);
        when(analysis.process(any(), any(), any())).thenAnswer(call -> {
            StreamingSession session = call.getArgument(0);
            FrameRecord frame = call.getArgument(1);
            session.startAnalysis(frame.metadata().sequence());
            entered.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            } finally {
                session.finishAnalysis(frame.metadata().sequence(), "INTERRUPTED", null);
            }
            return null;
        });
        var meters = new SimpleMeterRegistry();
        try (var async = new AsyncFrameProcessor(Strategy.ASYNC_UNBOUNDED, settings(Policy.DROP, 1, 1, 2),
                1, analysis, meters, () -> true)) {
            var session = session();
            async.process(session, reserve(session, 1), JPEG);
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(async.process(session, reserve(session, 2), JPEG).responseStatus()).isEqualTo(HttpStatus.ACCEPTED);
            assertThat(async.process(session, reserve(session, 3), JPEG).responseStatus()).isEqualTo(HttpStatus.ACCEPTED);
            async.checkSafety();
            async.close();
            assertThat(async.status().state()).isEqualTo("ABORTED");
            assertThat(async.status().stopReason()).isEqualTo("BACKLOG_LIMIT");
            assertThat(async.status().queueHighWater()).isEqualTo(2);
            assertThat(async.status().queuedFrames()).isZero();
            assertThat(session.result().failedSequences()).containsExactly(1, 2, 3);
        } finally {
            meters.close();
        }
    }

    @Test
    void shutdownCancelsAndRemovesQueuedSpoolFile() throws Exception {
        var entered = new CountDownLatch(1);
        var analysis = mock(SynchronousFrameProcessor.class);
        when(analysis.process(any(), any(), any())).thenAnswer(call -> {
            StreamingSession session = call.getArgument(0);
            FrameRecord frame = call.getArgument(1);
            int sequence = frame.metadata().sequence();
            session.startAnalysis(sequence);
            entered.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            } finally {
                session.finishAnalysis(sequence, "VISION_INTERRUPTED", null);
            }
            return null;
        });
        var meters = new SimpleMeterRegistry();
        try (var async = new AsyncFrameProcessor(Strategy.ASYNC_BOUNDED, settings(Policy.DISK_SPOOLING, 1, 1, 10),
                1, analysis, meters, () -> true)) {
            var session = session();
            async.process(session, reserve(session, 1), JPEG);
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            async.process(session, reserve(session, 2), JPEG);
            assertThat(async.process(session, reserve(session, 3), JPEG).frame().queueMedium()).isEqualTo("DISK");
            session.reportCapture(new StreamingSession.CaptureReport(3, NOW, NOW));
            session.completeTransmission();
            async.close();
            assertThat(session.result().failedSequences()).containsExactly(1, 2, 3);
            assertThat(async.status().diskFiles()).isZero();
            assertThat(temp.resolve("omniguardy-spool-v1/session-" + session.snapshot().sessionId())).doesNotExist();
        } finally {
            meters.close();
        }
    }

    @Test
    void fairSkipsCappedSessionWhilePartitionedFifoPreservesArrivalOrder() throws Exception {
        for (Strategy strategy : new Strategy[]{Strategy.ASYNC_SESSION_QUEUE, Strategy.ASYNC_SESSION_FAIR}) {
            var scheduler = new FrameScheduler(strategy, settings(Policy.DROP, 3, 2, 100));
            var slow = session();
            var normal = session();
            scheduler.enqueueMemory(slow, reserve(slow, 1), JPEG, 0);
            scheduler.enqueueMemory(slow, reserve(slow, 2), JPEG, 0);
            assertThat(scheduler.enqueueMemory(slow, reserve(slow, 3), JPEG, 0)).isNull();
            scheduler.enqueueMemory(normal, reserve(normal, 1), JPEG, 0);
            assertThat(scheduler.enqueueMemory(normal, reserve(normal, 2), JPEG, 0)).isNull();
            var first = scheduler.take();
            var second = scheduler.take();
            assertThat(first.session()).isSameAs(slow);
            assertThat(second.session()).isSameAs(strategy == Strategy.ASYNC_SESSION_FAIR ? normal : slow);
            scheduler.finished(first);
            scheduler.finished(second);
            assertThat(scheduler.take().session()).isSameAs(strategy == Strategy.ASYNC_SESSION_FAIR ? slow : normal);
        }
    }

    @Test
    void spoolEnforcesCapacityProtectsAnotherOwnerAndRecoversOnlyOwnedFiles() throws Exception {
        var settings = settings(Policy.DISK_SPOOLING, 1, 1, 100).spool();
        var root = temp.resolve("omniguardy-spool-v1");
        var orphanDir = Files.createDirectories(root.resolve("session-" + UUID.randomUUID()));
        Path orphan = Files.write(orphanDir.resolve(UUID.randomUUID() + ".jpg"), JPEG);
        Path original = Files.write(orphanDir.resolve("dataset.jpg"), JPEG);
        UUID session = UUID.randomUUID();
        var meters = new SimpleMeterRegistry();
        try (var spool = new DiskSpool(settings, 1, 4, meters)) {
            assertThat(orphan).doesNotExist();
            assertThat(original).exists();
            var ticket = spool.store(session, JPEG);
            assertThat(ticket.read()).containsExactly(JPEG);
            assertThat(spool.store(session, JPEG)).isNull();
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> new DiskSpool(settings, 1, 4, meters))
                    .isInstanceOf(java.io.IOException.class);
            ticket.release();
            assertThat(spool.usage().files()).isZero();
            assertThat(root.resolve("session-" + session)).doesNotExist();
        } finally {
            meters.close();
        }
    }

    private ProcessingProperties settings(Policy policy, int total, int session, int safetyBacklog) {
        return new ProcessingProperties(2, total, total * 4L, session, session * 4L, 1, policy,
                Duration.ofMillis(10), new ProcessingProperties.Spool(temp, 4, 16, Duration.ofMillis(100), 1),
                new ProcessingProperties.Admission(false, 5, 5, 100, 5, 100, 100),
                new ProcessingProperties.Safety(Duration.ofMinutes(1), safetyBacklog, 100),
                new ProcessingProperties.AckLoss(false, null, 0));
    }

    private static StreamingSession session() {
        return new StreamingSession(UUID.randomUUID(), 30, Duration.ofSeconds(7), 10, Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private static FrameRecord reserve(StreamingSession session, int sequence) {
        return session.receive(new FrameMetadata(session.snapshot().sessionId(), sequence, NOW, JPEG.length,
                JpegValidator.sha256(JPEG))).frame();
    }
}
