package com.omniguardy.streaminglab.experiment;

import static org.assertj.core.api.Assertions.assertThat;

import com.omniguardy.streaminglab.config.LabProperties;
import com.omniguardy.streaminglab.frame.model.FrameMetadata;
import com.omniguardy.streaminglab.vision.client.VisionClient;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

class MockVisionServerTest {

    @Test
    void appliesDelayAndFaultSelectorsDeterministically() {
        UUID selected = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        var settings = MockVisionServer.Settings.parse("--delay-ms=20", "--jitter-ms=5", "--seed=11",
                "--extra-session=" + selected, "--extra-delay-ms=70", "--fault=http-5xx",
                "--fault-session=" + selected, "--fault-sequence=2");
        assertThat(settings.delay(selected, 2) - settings.delay(other, 2)).isEqualTo(70);
        assertThat(settings.delay(other, 2)).isBetween(15, 25).isEqualTo(settings.delay(other, 2));
        assertThat(settings.faultFor(selected, 2)).isEqualTo(MockVisionServer.Fault.HTTP_5XX);
        assertThat(settings.faultFor(other, 2)).isEqualTo(MockVisionServer.Fault.NONE);
        assertThat(settings.faultFor(selected, 1)).isEqualTo(MockVisionServer.Fault.NONE);
    }

    @Test
    void fiveHundredFailsTheStreamingVisionCall() throws Exception {
        var settings = MockVisionServer.Settings.parse("--port=0", "--fault=http-5xx", "--fault-sequence=1");
        try (var mock = new MockVisionServer(settings, Clock.systemUTC(), (session, sequence, ms) -> {})) {
            var registry = new SimpleMeterRegistry();
            try (var vision = new VisionClient(properties(mock.port()), registry)) {
                mock.start();
                var sample = JpegDataset.create(16, 16, 0.8f, 42, 1).getFirst();
                var result = vision.analyze(new FrameMetadata(UUID.randomUUID(), 1, Instant.now(),
                        sample.jpeg().length, sample.sha256()), sample.jpeg());
                assertThat(result.responseStatus()).isEqualTo(HttpStatus.BAD_GATEWAY);
                assertThat(result.failure()).isEqualTo("VISION_HTTP_500");
                assertThat(result.elapsedNanos()).isPositive();
            } finally {
                registry.close();
            }
        }
    }

    @Test
    void lostResponsesPreserveOneLogicalFrameAndBothAttempts() throws Exception {
        var settings = MockVisionServer.Settings.parse("--port=0", "--fault=response-loss", "--fault-sequence=2", "--idempotency=false");
        try (var mock = new MockVisionServer(settings, Clock.systemUTC(), (session, sequence, ms) -> {});
             var client = HttpClient.newHttpClient()) {
            mock.start();
            var sample = JpegDataset.create(16, 16, 0.8f, 42, 1).getFirst();
            URI uri = URI.create("http://127.0.0.1:" + mock.port() + "/vision/sessions/" + UUID.randomUUID());
            var upload = HttpRequest.newBuilder(URI.create(uri + "/frames/2")).timeout(Duration.ofSeconds(2))
                    .header("Content-Type", "image/jpeg").header("X-Frame-Sha256", sample.sha256())
                    .POST(HttpRequest.BodyPublishers.ofByteArray(sample.jpeg())).build();
            for (int i = 0; i < 2; i++) {
                org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> client.send(upload, HttpResponse.BodyHandlers.discarding())).isInstanceOf(IOException.class);
            }
            var query = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(2)).build();
            String result = client.send(query, HttpResponse.BodyHandlers.ofString()).body();
            assertThat(result).contains("\"attempts\":2", "\"processedFrames\":1", "\"successfulAttempts\":2",
                    "\"RESPONSE_LOST\":2");
        }
    }

    @Test
    void visionRetryRecoversLostResponseWithOneLogicalAnalysis() throws Exception {
        var settings = MockVisionServer.Settings.parse("--port=0", "--fault=response-loss", "--fault-sequence=1");
        try (var mock = new MockVisionServer(settings, Clock.systemUTC(), (session, sequence, ms) -> {})) {
            var registry = new SimpleMeterRegistry();
            try (var client = HttpClient.newHttpClient();
                 var vision = new VisionClient(retryProperties(mock.port()), registry)) {
                mock.start();
                var sample = JpegDataset.create(16, 16, 0.8f, 42, 1).getFirst();
                UUID id = UUID.randomUUID();
                var frame = new FrameMetadata(id, 1, Instant.now(), sample.jpeg().length, sample.sha256());
                assertThat(vision.analyze(frame, sample.jpeg()).responseStatus()).isEqualTo(HttpStatus.OK);
                assertThat(registry.get("lab.vision.retries").counter().count()).isEqualTo(1);
                URI uri = URI.create("http://127.0.0.1:" + mock.port() + "/vision/sessions/" + id);
                var query = HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(2)).build();
                assertThat(client.send(query, HttpResponse.BodyHandlers.ofString()).body())
                        .contains("\"attempts\":2", "\"processedFrames\":1", "\"successfulAttempts\":1",
                                "\"RESPONSE_LOST\":1", "\"REPLAYED\":1");
                var other = JpegDataset.create(16, 16, 0.8f, 43, 1).getFirst();
                var conflict = new FrameMetadata(id, 1, frame.generatedAt(), other.jpeg().length, other.sha256());
                assertThat(vision.analyze(conflict, other.jpeg()).failure()).isEqualTo("VISION_HTTP_409");
                assertThat(registry.get("lab.vision.retries").counter().count()).isEqualTo(1);
            } finally {
                registry.close();
            }
        }
    }

    @Test
    void visionRetryStopsAfterConfiguredAttemptsOnPersistentFailure() throws Exception {
        var settings = MockVisionServer.Settings.parse("--port=0", "--fault=http-5xx");
        try (var mock = new MockVisionServer(settings, Clock.systemUTC(), (session, sequence, ms) -> {})) {
            var registry = new SimpleMeterRegistry();
            try (var vision = new VisionClient(retryProperties(mock.port()), registry)) {
                mock.start();
                var sample = JpegDataset.create(16, 16, 0.8f, 42, 1).getFirst();
                var metadata = new FrameMetadata(UUID.randomUUID(), 1, Instant.now(), sample.jpeg().length, sample.sha256());
                assertThat(vision.analyze(metadata, sample.jpeg()).failure()).isEqualTo("VISION_HTTP_500");
                assertThat(registry.get("lab.vision.retries").counter().count()).isEqualTo(1);
                assertThat(registry.get("lab.vision.request").timer().count()).isEqualTo(2);
            } finally {
                registry.close();
            }
        }
    }

    @Test
    void cameraDistinguishesReceiptFromAnalysisAndSkipsTerminalFailures() {
        assertThat(VirtualCamera.classify(202, "QUEUED")).isEqualTo("ACCEPTED");
        assertThat(VirtualCamera.classify(200, "SUCCEEDED")).isEqualTo("SUCCEEDED");
        assertThat(VirtualCamera.classify(200, "FAILED")).isEqualTo("FRAME_FAILED");
        assertThat(VirtualCamera.classify(202, "")).isEqualTo("ACK_LOST");
        assertThat(VirtualCamera.retryable(202, "RECEIVED")).isTrue();
        assertThat(VirtualCamera.retryable(503, "")).isTrue();
        assertThat(VirtualCamera.retryable(429, "FAILED")).isFalse();
        assertThat(VirtualCamera.retryable(409, "")).isFalse();
    }

    private static LabProperties retryProperties(int port) {
        return new LabProperties("sync", null, new LabProperties.Vision(URI.create("http://127.0.0.1:" + port),
                Duration.ofSeconds(1), Duration.ofSeconds(2), 1, 1, Duration.ofMillis(1), Duration.ofSeconds(5)), null);
    }

    private static LabProperties properties(int port) {
        return new LabProperties("sync", null, new LabProperties.Vision(URI.create("http://127.0.0.1:" + port),
                Duration.ofSeconds(1), Duration.ofSeconds(2), 1), null);
    }
}
