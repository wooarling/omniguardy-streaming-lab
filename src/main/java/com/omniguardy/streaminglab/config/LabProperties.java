package com.omniguardy.streaminglab.config;

import java.net.URI;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("lab")
public record LabProperties(String strategy, Capture capture, Vision vision, Sessions sessions) {

    public LabProperties {
        ProcessingProperties.Strategy.parse(strategy);
    }

    public enum JpegReadMode { BASELINE, OPTIMIZED }

    public record Capture(int targetFps, Duration captureDuration, int maxFrames,
                          int maxJpegBytes, long maxJpegPixels,
                          @DefaultValue("BASELINE") JpegReadMode jpegReadMode) {
        public Capture(int targetFps, Duration captureDuration, int maxFrames,
                       int maxJpegBytes, long maxJpegPixels) {
            this(targetFps, captureDuration, maxFrames, maxJpegBytes, maxJpegPixels, JpegReadMode.BASELINE);
        }

        @ConstructorBinding
        public Capture {
            requirePositive(captureDuration);
            if (targetFps < 1 || maxFrames < 1 || maxFrames == Integer.MAX_VALUE || maxJpegBytes < 4 || maxJpegBytes == Integer.MAX_VALUE
                    || maxJpegPixels < 1 || captureDuration.multipliedBy(targetFps)
                            .compareTo(Duration.ofSeconds(maxFrames)) > 0) {
                throw new IllegalArgumentException("Invalid lab.capture settings");
            }
        }
    }

    public record Vision(URI baseUrl, Duration connectTimeout, Duration requestTimeout, int maxConcurrent,
                         @DefaultValue("0") int retries,
                         @DefaultValue("50ms") Duration retryInterval,
                         @DefaultValue("10s") Duration retryTimeout) {
        public Vision(URI baseUrl, Duration connectTimeout, Duration requestTimeout, int maxConcurrent) {
            this(baseUrl, connectTimeout, requestTimeout, maxConcurrent, 0, Duration.ofMillis(50), Duration.ofSeconds(10));
        }

        @ConstructorBinding
        public Vision {
            ProcessingProperties.positive(connectTimeout);
            ProcessingProperties.positive(requestTimeout);
            ProcessingProperties.positive(retryInterval);
            ProcessingProperties.positive(retryTimeout);
            if (retries < 0 || retries > 10) {
                throw new IllegalArgumentException("Invalid Vision retry count");
            }
            if (baseUrl.getHost() == null || !("http".equals(baseUrl.getScheme())
                    || "https".equals(baseUrl.getScheme())) || maxConcurrent < 1) {
                throw new IllegalArgumentException("Invalid lab.vision settings");
            }
        }
    }

    public record Sessions(int maxSessions, Duration terminalRetention, Duration idleRetention,
                           Duration cleanupInterval) {
        public Sessions {
            requirePositive(terminalRetention);
            requirePositive(idleRetention);
            requirePositive(cleanupInterval);
            if (maxSessions < 1 || cleanupInterval.toMillis() < 1) {
                throw new IllegalArgumentException("Invalid lab.sessions settings");
            }
        }
    }

    private static void requirePositive(Duration duration) {
        if (duration.isZero() || duration.isNegative()) {
            throw new IllegalArgumentException("Duration must be positive");
        }
    }
}
