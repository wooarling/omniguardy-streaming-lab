package com.omniguardy.streaminglab.config;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;
import java.util.UUID;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("lab.processing")
public record ProcessingProperties(int workers, int queueCapacity, long queueBytes, int sessionCapacity,
                                   long sessionBytes, int sessionInFlight, Policy policy, Duration blockTimeout,
                                   Spool spool, Admission admission, Safety safety, AckLoss ackLoss) {
    public enum Strategy {
        SYNC, ASYNC_UNBOUNDED, ASYNC_BOUNDED, ASYNC_SESSION_QUEUE, ASYNC_SESSION_FAIR;

        public static Strategy parse(String value) {
            return valueOf(value.replace('-', '_').toUpperCase(Locale.ROOT));
        }

        public boolean partitioned() {
            return this == ASYNC_SESSION_QUEUE || this == ASYNC_SESSION_FAIR;
        }
    }

    public enum Policy { BLOCKING, DROP, DISK_SPOOLING }

    public ProcessingProperties {
        if (workers < 1 || workers > 128 || queueCapacity < 1 || queueBytes < 1 || sessionCapacity < 1
                || sessionBytes < 1 || sessionInFlight < 1 || policy == null) {
            throw new IllegalArgumentException("Invalid lab.processing settings");
        }
        positive(blockTimeout);
    }

    public record Spool(Path directory, int maxFiles, long maxBytes, Duration waitTimeout, int deleteRetries) {
        public Spool {
            if (directory == null || maxFiles < 1 || maxBytes < 1 || deleteRetries < 0 || deleteRetries > 10) {
                throw new IllegalArgumentException("Invalid lab.processing.spool settings");
            }
            positive(waitTimeout);
        }
    }

    public record Admission(boolean enabled, int maxActiveSessions, int maxQueuedFrames, long maxQueuedBytes,
                            int maxDiskFiles, long maxDiskBytes, int maxHeapPercent) {
        public Admission {
            if (maxActiveSessions < 1 || maxQueuedFrames < 1 || maxQueuedBytes < 1 || maxDiskFiles < 1
                    || maxDiskBytes < 1 || maxHeapPercent < 1 || maxHeapPercent > 100) {
                throw new IllegalArgumentException("Invalid lab.processing.admission settings");
            }
        }
    }

    public record Safety(Duration maxDuration, int maxBacklog, int maxHeapPercent) {
        public Safety {
            positive(maxDuration);
            if (maxBacklog < 1 || maxHeapPercent < 1 || maxHeapPercent > 100) {
                throw new IllegalArgumentException("Invalid lab.processing.safety settings");
            }
        }
    }

    public record AckLoss(boolean enabled, UUID sessionId, int sequence) {
        public AckLoss {
            if (sequence < 0) {
                throw new IllegalArgumentException("ACK loss sequence must be nonnegative");
            }
        }

        public boolean matches(UUID id, int frameSequence) {
            return enabled && (sessionId == null || sessionId.equals(id))
                    && (sequence == 0 || sequence == frameSequence);
        }
    }

    static void positive(Duration duration) {
        if (duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException("Duration must be positive");
        }
        duration.toNanos();
    }
}
