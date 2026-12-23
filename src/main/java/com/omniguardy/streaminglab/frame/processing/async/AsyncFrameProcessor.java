package com.omniguardy.streaminglab.frame.processing.async;

import com.omniguardy.streaminglab.config.ProcessingProperties;
import com.omniguardy.streaminglab.config.ProcessingProperties.Policy;
import com.omniguardy.streaminglab.config.ProcessingProperties.Strategy;
import com.omniguardy.streaminglab.frame.model.FrameRecord;
import com.omniguardy.streaminglab.frame.model.JpegValidator;
import com.omniguardy.streaminglab.frame.processing.FrameProcessor;
import com.omniguardy.streaminglab.frame.processing.ProcessingStatus;
import com.omniguardy.streaminglab.frame.processing.backpressure.DiskSpool;
import com.omniguardy.streaminglab.frame.processing.scheduling.FrameScheduler;
import com.omniguardy.streaminglab.frame.processing.sync.SynchronousFrameProcessor;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;

public final class AsyncFrameProcessor implements FrameProcessor, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(AsyncFrameProcessor.class);
    private static final String CLOSED = "SERVER_SHUTDOWN";

    private final Strategy strategy;
    private final ProcessingProperties settings;
    private final SynchronousFrameProcessor analysis;
    private final FrameScheduler scheduler;
    private final DiskSpool spool;
    private final ExecutorService workers;
    private final MeterRegistry meters;
    private final BooleanSupplier activeSessions;
    private final AtomicReference<String> stopReason = new AtomicReference<>();
    private final AtomicLong started = new AtomicLong();

    public AsyncFrameProcessor(Strategy strategy, ProcessingProperties settings, int visionLimit,
                               SynchronousFrameProcessor analysis, MeterRegistry meters,
                               BooleanSupplier activeSessions) throws IOException {
        this.strategy = strategy;
        this.settings = settings;
        this.analysis = analysis;
        this.meters = meters;
        this.activeSessions = activeSessions;
        this.scheduler = new FrameScheduler(strategy, settings);
        this.spool = strategy != Strategy.ASYNC_UNBOUNDED && settings.policy() == Policy.DISK_SPOOLING
                ? new DiskSpool(settings.spool(),
                        strategy.partitioned() ? settings.sessionCapacity() : settings.spool().maxFiles(),
                        strategy.partitioned() ? settings.sessionBytes() : settings.spool().maxBytes(), meters)
                : null;
        int parallelism = Math.min(settings.workers(), visionLimit);
        workers = Executors.newFixedThreadPool(parallelism, Thread.ofPlatform().name("frame-worker-", 1).factory());
        meters.gauge("lab.queue.frames", this, processor -> processor.scheduler.load().queued());
        meters.gauge("lab.queue.frames.high.water", this, processor -> processor.scheduler.load().highWater());
        meters.gauge("lab.queue.jpeg.bytes", this, processor -> processor.scheduler.load().memoryBytes());
        meters.gauge("lab.queue.jpeg.bytes.high.water", this, processor -> processor.scheduler.load().maxMemoryBytes());
        meters.gauge("lab.worker.active", this, processor -> processor.scheduler.load().active());
        meters.gauge("lab.spool.files", this, processor -> processor.diskUsage().files());
        meters.gauge("lab.spool.bytes", this, processor -> processor.diskUsage().bytes());
        meters.gauge("lab.experiment.aborted", this, processor -> "ABORTED".equals(processor.status().state()) ? 1 : 0);
        for (int i = 0; i < parallelism; i++) {
            workers.execute(this::work);
        }
    }

    @Override
    public void startExperiment() {
        started.compareAndSet(0, System.nanoTime());
        checkSafety();
    }

    @Override
    public boolean acceptingFrames() {
        return stopReason.get() == null;
    }

    @Override
    public ProcessingResponse process(StreamingSession session, FrameRecord frame, byte[] jpeg) {
        startExperiment();
        if (stopReason.get() != null) {
            return stopped(session, frame);
        }
        try {
            var queued = scheduler.enqueueMemory(session, frame, jpeg, 0);
            if (queued != null) {
                return accepted(queued);
            }
            if (stopReason.get() != null) {
                return stopped(session, frame);
            }
            count("saturated");
            return switch (settings.policy()) {
                case DROP -> fail(session, frame, "QUEUE_DROPPED", HttpStatus.TOO_MANY_REQUESTS);
                case BLOCKING -> block(session, frame, jpeg);
                case DISK_SPOOLING -> spool(session, frame, jpeg);
            };
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return fail(session, frame, "QUEUE_INTERRUPTED", HttpStatus.SERVICE_UNAVAILABLE);
        } catch (RuntimeException ex) {
            LOG.error("Queue submission failed", ex);
            return fail(session, frame, "QUEUE_ERROR", HttpStatus.SERVICE_UNAVAILABLE);
        }
    }

    private ProcessingResponse block(StreamingSession session, FrameRecord frame, byte[] jpeg) throws InterruptedException {
        long began = System.nanoTime();
        count("block_wait");
        FrameRecord queued;
        try {
            queued = scheduler.enqueueMemory(session, frame, jpeg, settings.blockTimeout().toNanos());
        } finally {
            meters.timer("lab.queue.block.wait").record(System.nanoTime() - began, TimeUnit.NANOSECONDS);
        }
        if (queued != null) {
            return accepted(queued);
        }
        return stopReason.get() != null ? stopped(session, frame)
                : fail(session, frame, "QUEUE_BLOCK_TIMEOUT", HttpStatus.TOO_MANY_REQUESTS);
    }

    private ProcessingResponse spool(StreamingSession session, FrameRecord frame, byte[] jpeg) throws InterruptedException {
        long began = System.nanoTime();
        try {
            var file = spool.store(frame.metadata().sessionId(), jpeg);
            if (file == null) {
                return stopReason.get() != null ? stopped(session, frame)
                        : fail(session, frame, "SPOOL_CAPACITY_LIMIT", HttpStatus.TOO_MANY_REQUESTS);
            }
            FrameRecord queued = null;
            try {
                queued = scheduler.enqueueDisk(session, frame, file);
                if (queued == null) {
                    return stopped(session, frame);
                }
            } finally {
                if (queued == null) {
                    file.release();
                }
            }
            count("spooled");
            return accepted(queued);
        } catch (DiskSpool.WriteDeadlineException ex) {
            return fail(session, frame, "SPOOL_WRITE_TIMEOUT", HttpStatus.TOO_MANY_REQUESTS);
        } catch (IOException ex) {
            LOG.warn("Could not spool a frame", ex);
            return fail(session, frame, "SPOOL_WRITE_ERROR", HttpStatus.SERVICE_UNAVAILABLE);
        } finally {
            meters.timer("lab.spool.submit").record(System.nanoTime() - began, TimeUnit.NANOSECONDS);
        }
    }

    private ProcessingResponse accepted(FrameRecord frame) {
        count("accepted");
        return new ProcessingResponse(frame, HttpStatus.ACCEPTED);
    }

    private ProcessingResponse stopped(StreamingSession session, FrameRecord frame) {
        return fail(session, frame, "EXPERIMENT_STOPPED", HttpStatus.SERVICE_UNAVAILABLE);
    }

    private ProcessingResponse fail(StreamingSession session, FrameRecord frame, String reason, HttpStatus status) {
        count(reason.toLowerCase(java.util.Locale.ROOT));
        return new ProcessingResponse(session.finishAnalysis(frame.metadata().sequence(), reason, null), status);
    }

    private void count(String outcome) {
        meters.counter("lab.queue.events", "outcome", outcome).increment();
    }

    private void work() {
        try {
            QueuedFrame job;
            while ((job = scheduler.take()) != null) {
                try {
                    if (stopReason.get() != null) {
                        stopped(job.session(), job.frame());
                        continue;
                    }
                    job.session().markDispatched(job.frame().metadata().sequence());
                    byte[] jpeg = job.readJpeg();
                    if (job.disk() != null && !JpegValidator.sha256(jpeg).equals(job.frame().metadata().sha256())) {
                        fail(job.session(), job.frame(), "SPOOL_CHECKSUM_MISMATCH", HttpStatus.UNPROCESSABLE_ENTITY);
                        continue;
                    }
                    analysis.process(job.session(), job.frame(), jpeg);
                } catch (IOException ex) {
                    LOG.warn("Could not read a spooled frame", ex);
                    fail(job.session(), job.frame(), "SPOOL_READ_ERROR", HttpStatus.SERVICE_UNAVAILABLE);
                } catch (RuntimeException ex) {
                    // 읽기·분석 중 예기치 않은 오류에도 예약을 남겨 두지 않는다.
                    job.session().failIfPending(job.frame().metadata().sequence(), "WORKER_ERROR");
                    count("worker_error");
                    LOG.error("Frame analysis failed", ex);
                } finally {
                    try {
                        job.release();
                    } finally {
                        scheduler.finished(job);
                    }
                }
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    @Scheduled(fixedDelay = 100)
    public void checkSafety() {
        long first = started.get();
        if (first == 0 || stopReason.get() != null) {
            return;
        }
        var safety = settings.safety();
        if (scheduler.load().highWater() >= safety.maxBacklog()) {
            stop("BACKLOG_LIMIT");
        } else {
            // 정상 경로에서는 세션 전체를 순회하지 않는다. 종료 조건에 닿을 때만 활성 세션을 확인한다.
            String candidate = System.nanoTime() - first >= safety.maxDuration().toNanos() ? "MAX_DURATION"
                    : heapPercent() >= safety.maxHeapPercent() ? "HEAP_LIMIT" : null;
            if (candidate != null && activeSessions.getAsBoolean()) {
                stop(candidate);
            }
        }
    }

    public static int heapPercent() {
        var heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        return heap.getMax() <= 0 ? 0 : (int) (heap.getUsed() * 100.0 / heap.getMax());
    }

    private DiskSpool.Usage diskUsage() {
        return spool == null ? new DiskSpool.Usage(0, 0) : spool.usage();
    }

    @Override
    public ProcessingStatus status() {
        var load = scheduler.load();
        var disk = diskUsage();
        String reason = stopReason.get();
        String state = reason == null ? (started.get() == 0 ? "READY" : "RUNNING") : CLOSED.equals(reason) ? "STOPPED" : "ABORTED";
        return new ProcessingStatus(strategy.name(), state, reason, load.queued(), load.highWater(), load.memoryFrames(),
                load.memoryBytes(), load.maxMemoryBytes(), load.active(), disk.files(), disk.bytes());
    }

    private void stop(String reason) {
        if (!stopReason.compareAndSet(null, reason)) {
            return;
        }
        var abandoned = scheduler.close();
        workers.shutdownNow();
        if (spool != null) {
            spool.close();
        }
        if (!CLOSED.equals(reason)) {
            LOG.warn("Streaming experiment aborted: {}", reason);
            meters.counter("lab.experiment.stop", "reason", reason).increment();
        }
        for (QueuedFrame job : abandoned) {
            try {
                stopped(job.session(), job.frame());
            } finally {
                job.release();
            }
        }
    }

    @Override
    @PreDestroy
    public void close() {
        stop(CLOSED);
        try {
            workers.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
