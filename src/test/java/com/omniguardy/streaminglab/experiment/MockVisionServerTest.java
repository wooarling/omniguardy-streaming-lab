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
        try (var mock = new MockVisionServer(settings, Clock.systemUTC(), (session, sequence, ms) -> {});
             var registry = new SimpleMeterRegistry();
             var vision = new VisionClient(properties(mock.port()), registry)) {
            mock.start();
            var sample = JpegDataset.create(16, 16, 0.8f, 42, 1).getFirst();
            var result = vision.analyze(new FrameMetadata(UUID.randomUUID(), 1, Instant.now(),
                    sample.jpeg().length, sample.sha256()), sample.jpeg());
            assertThat(result.responseStatus()).isEqualTo(HttpStatus.BAD_GATEWAY);
            assertThat(result.failure()).isEqualTo("VISION_HTTP_500");
            assertThat(result.elapsedNanos()).isPositive();
        }
    }

    @Test
    void lostResponsesPreserveOneLogicalFrameAndBothAttempts() throws Exception {
        var settings = MockVisionServer.Settings.parse("--port=0", "--fault=response-loss", "--fault-sequence=2");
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

    private static LabProperties properties(int port) {
        return new LabProperties("sync", null, new LabProperties.Vision(URI.create("http://127.0.0.1:" + port),
                Duration.ofSeconds(1), Duration.ofSeconds(2), 1), null);
    }
}
