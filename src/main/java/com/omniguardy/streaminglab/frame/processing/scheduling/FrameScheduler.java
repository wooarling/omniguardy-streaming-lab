package com.omniguardy.streaminglab.frame.processing.scheduling;

import com.omniguardy.streaminglab.config.ProcessingProperties;
import com.omniguardy.streaminglab.config.ProcessingProperties.Strategy;
import com.omniguardy.streaminglab.frame.model.FrameRecord;
import com.omniguardy.streaminglab.frame.processing.async.QueuedFrame;
import com.omniguardy.streaminglab.frame.processing.backpressure.DiskSpool;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

public final class FrameScheduler {

    public record Load(int queued, int highWater, int memoryFrames, long memoryBytes, long maxMemoryBytes, int active) {}

    private static final class Usage {
        int frames;
        long bytes;
    }

    private final Strategy strategy;
    private final ProcessingProperties settings;
    private final ArrayDeque<QueuedFrame> fifo = new ArrayDeque<>();
    private final LinkedHashMap<UUID, ArrayDeque<QueuedFrame>> sessionQueues = new LinkedHashMap<>();
    private final ArrayDeque<UUID> arrivalOrder = new ArrayDeque<>();
    private final Map<UUID, Usage> memoryBySession = new HashMap<>();
    private final Map<UUID, Integer> activeBySession = new HashMap<>();
    private int queued;
    private int highWater;
    private int memoryFrames;
    private long memoryBytes;
    private long maxMemoryBytes;
    private int active;
    private boolean closed;

    public FrameScheduler(Strategy strategy, ProcessingProperties settings) {
        this.strategy = strategy;
        this.settings = settings;
    }

    public synchronized FrameRecord enqueueMemory(StreamingSession session, FrameRecord frame, byte[] jpeg,
                                                   long waitNanos) throws InterruptedException {
        UUID id = frame.metadata().sessionId();
        long start = System.nanoTime();
        while (!closed && !fits(id, jpeg.length) && waitNanos > 0) {
            long remaining = waitNanos - (System.nanoTime() - start);
            if (remaining <= 0) {
                return null;
            }
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
        }
        if (closed || !fits(id, jpeg.length)) {
            return null;
        }
        FrameRecord reserved = session.queue(frame.metadata().sequence(), "MEMORY");
        memoryFrames++;
        memoryBytes += jpeg.length;
        maxMemoryBytes = Math.max(maxMemoryBytes, memoryBytes);
        if (strategy.partitioned()) {
            Usage usage = memoryBySession.computeIfAbsent(id, ignored -> new Usage());
            usage.frames++;
            usage.bytes += jpeg.length;
        }
        add(new QueuedFrame(session, reserved, jpeg, null));
        return reserved;
    }

    public synchronized FrameRecord enqueueDisk(StreamingSession session, FrameRecord frame, DiskSpool.FileRef file) {
        if (closed) {
            return null;
        }
        FrameRecord reserved = session.queue(frame.metadata().sequence(), "DISK");
        add(new QueuedFrame(session, reserved, null, file));
        return reserved;
    }

    private boolean fits(UUID id, int size) {
        if (strategy == Strategy.ASYNC_UNBOUNDED) {
            return true;
        }
        if (memoryFrames >= settings.queueCapacity() || size > settings.queueBytes() - memoryBytes) {
            return false;
        }
        if (!strategy.partitioned()) {
            return true;
        }
        Usage usage = memoryBySession.get(id);
        return size <= settings.sessionBytes() - (usage == null ? 0 : usage.bytes)
                && (usage == null || usage.frames < settings.sessionCapacity());
    }

    private void add(QueuedFrame job) {
        if (strategy.partitioned()) {
            sessionQueues.computeIfAbsent(job.sessionId(), ignored -> new ArrayDeque<>()).addLast(job);
            if (strategy == Strategy.ASYNC_SESSION_QUEUE) {
                arrivalOrder.addLast(job.sessionId());
            }
        } else {
            fifo.addLast(job);
        }
        queued++;
        highWater = Math.max(highWater, queued);
        notifyAll();
    }

    public synchronized QueuedFrame take() throws InterruptedException {
        while (!closed) {
            QueuedFrame job = switch (strategy) {
                case ASYNC_SESSION_FAIR -> pollFair();
                case ASYNC_SESSION_QUEUE -> pollPartitionedFifo();
                default -> fifo.pollFirst();
            };
            if (job != null) {
                queued--;
                if (job.memory() != null) {
                    memoryFrames--;
                    memoryBytes -= job.memory().length;
                    if (strategy.partitioned()) {
                        Usage usage = memoryBySession.get(job.sessionId());
                        usage.bytes -= job.memory().length;
                        if (--usage.frames == 0) {
                            memoryBySession.remove(job.sessionId());
                        }
                    }
                }
                active++;
                notifyAll();
                return job;
            }
            wait();
        }
        return null;
    }

    private QueuedFrame pollPartitionedFifo() {
        // 세션별 Queue에서 데이터를 꺼내되, 전역 표식의 순서대로 할당해 FIFO 기준선을 유지한다.
        UUID id = arrivalOrder.pollFirst();
        if (id == null) {
            return null;
        }
        var queue = sessionQueues.get(id);
        QueuedFrame job = queue.removeFirst();
        if (queue.isEmpty()) {
            sessionQueues.remove(id);
        }
        return job;
    }

    private QueuedFrame pollFair() {
        // 이미 한도에 도달한 세션은 한 바퀴만 건너뛴다. 반환 작업이 없으면 Worker는 조건을 기다린다.
        int candidates = sessionQueues.size();
        for (int i = 0; i < candidates; i++) {
            var next = sessionQueues.pollFirstEntry();
            UUID id = next.getKey();
            var frames = next.getValue();
            QueuedFrame chosen = null;
            if (activeBySession.getOrDefault(id, 0) < settings.sessionInFlight()) {
                chosen = frames.removeFirst();
                activeBySession.merge(id, 1, Integer::sum);
            }
            if (!frames.isEmpty()) {
                sessionQueues.putLast(id, frames);
            }
            if (chosen != null) {
                return chosen;
            }
        }
        return null;
    }

    public synchronized void finished(QueuedFrame job) {
        active--;
        if (strategy == Strategy.ASYNC_SESSION_FAIR) {
            activeBySession.computeIfPresent(job.sessionId(), (id, count) -> count == 1 ? null : count - 1);
        }
        notifyAll();
    }

    public synchronized Load load() {
        return new Load(queued, highWater, memoryFrames, memoryBytes, maxMemoryBytes, active);
    }

    public synchronized List<QueuedFrame> close() {
        closed = true;
        var remaining = new ArrayList<>(fifo);
        sessionQueues.values().forEach(remaining::addAll);
        fifo.clear();
        sessionQueues.clear();
        arrivalOrder.clear();
        memoryBySession.clear();
        queued = 0;
        memoryFrames = 0;
        memoryBytes = 0;
        notifyAll();
        return remaining;
    }
}
