package com.omniguardy.streaminglab.experiment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

import com.omniguardy.streaminglab.StreamingLabApplication;
import com.omniguardy.streaminglab.frame.model.JpegValidator;
import com.omniguardy.streaminglab.exception.LabException;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import javax.imageio.ImageIO;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

@SpringBootTest(classes = StreamingLabApplication.class, properties = "lab.vision.request-timeout=2s")
@AutoConfigureMockMvc
class StreamingApiTest {

    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final CountDownLatch VISION_ENTERED = new CountDownLatch(1);
    private static final CountDownLatch VISION_RELEASE = new CountDownLatch(1);
    private static final CountDownLatch TIMEOUT_RELEASE = new CountDownLatch(1);
    private static final MockVisionServer MOCK = startMock();

    @Autowired MockMvc mvc;

    @DynamicPropertySource
    static void visionUrl(DynamicPropertyRegistry registry) {
        registry.add("lab.vision.base-url", () -> "http://127.0.0.1:" + MOCK.port());
    }

    @AfterAll
    static void stopMock() {
        MOCK.close();
    }

    @Test
    void completesApiFlowWithValidJpegAndExposesConflictAndCleanup() throws Exception {
        String session = create();
        var jpeg = sample(42);
        mvc.perform(upload(session, 1, jpeg)).andExpect(status().isOk())
                .andExpect(jsonPath("$.received").value(true)).andExpect(jsonPath("$.frame.state").value("SUCCEEDED"));
        mvc.perform(upload(session, 1, jpeg)).andExpect(status().isOk()).andExpect(jsonPath("$.duplicate").value(true));
        mvc.perform(upload(session, 1, sample(43))).andExpect(status().isConflict())
                .andExpect(jsonPath("$.code").value("CHECKSUM_CONFLICT"));
        mvc.perform(capture(session, 1)).andExpect(status().isOk())
                .andExpect(jsonPath("$.analysisState").value("COMPLETE"))
                .andExpect(jsonPath("$.transmissionState").value("RECEIVING"));
        mvc.perform(put(session + "/transmission-completion")).andExpect(status().isOk())
                .andExpect(jsonPath("$.state").value("COMPLETE"));
        mvc.perform(get(session + "/result")).andExpect(status().isOk())
                .andExpect(jsonPath("$.missingSequences").isEmpty()).andExpect(jsonPath("$.frames[0].metadata.sequence").value(1));
        assertThat(mockResult(session)).contains("\"attempts\":1", "\"processedFrames\":1");
        mvc.perform(delete(session)).andExpect(status().isNoContent());
        mvc.perform(get(session)).andExpect(status().isNotFound());
    }

    @Test
    void concurrentDuplicateReturnsPendingAndAnotherSessionProgresses() throws Exception {
        String first = create();
        String second = create();
        var jpeg = sample(42);
        try (var worker = Executors.newSingleThreadExecutor()) {
            var original = worker.submit(() -> mvc.perform(upload(first, 4, jpeg)).andReturn().getResponse().getStatus());
            try {
                assertThat(VISION_ENTERED.await(5, TimeUnit.SECONDS)).isTrue();
                mvc.perform(upload(first, 4, jpeg)).andExpect(status().isAccepted())
                        .andExpect(jsonPath("$.frame.state").value("PROCESSING"));
                mvc.perform(delete(first)).andExpect(status().isConflict());
                mvc.perform(upload(second, 1, jpeg)).andExpect(status().isOk());
            } finally {
                VISION_RELEASE.countDown();
            }
            assertThat(original.get(5, TimeUnit.SECONDS)).isEqualTo(200);
        }
        assertThat(mockResult(first)).contains("\"attempts\":1");
    }

    @Test
    void visionTimeoutIsRetainedAsAFrameFailureAndMissingFramesRemainVisible() throws Exception {
        String session = create();
        try {
            mvc.perform(upload(session, 3, sample(42))).andExpect(status().isGatewayTimeout())
                    .andExpect(jsonPath("$.received").value(true))
                    .andExpect(jsonPath("$.frame.failure").value("VISION_TIMEOUT"));
            mvc.perform(capture(session, 3)).andExpect(status().isOk());
            mvc.perform(put(session + "/transmission-completion")).andExpect(status().isOk())
                    .andExpect(jsonPath("$.state").value("INCOMPLETE"));
            mvc.perform(get(session + "/result")).andExpect(status().isOk())
                    .andExpect(jsonPath("$.missingSequences[0]").value(1))
                    .andExpect(jsonPath("$.missingSequences[1]").value(2))
                    .andExpect(jsonPath("$.failedSequences[0]").value(3));
            mvc.perform(delete(session)).andExpect(status().isNoContent());
        } finally {
            TIMEOUT_RELEASE.countDown();
        }
    }

    @Test
    void rejectsInvalidJpegBeforeReservation() throws Exception {
        String session = create();
        mvc.perform(upload(session, 1, new JpegDataset.Sample(new byte[]{1, 2, 3}, "0".repeat(64))))
                .andExpect(status().isUnprocessableEntity()).andExpect(jsonPath("$.code").value("INVALID_JPEG"));
        mvc.perform(get(session)).andExpect(jsonPath("$.receivedFrames").value(0));
    }

    @Test
    void seededJpegIsDecodableAndRepeatable() throws Exception {
        var sample = sample(42);
        assertThat(sample.jpeg()).containsExactly(sample(42).jpeg());
        assertThat(sample.sha256()).isNotEqualTo(sample(43).sha256());
        var image = ImageIO.read(new ByteArrayInputStream(sample.jpeg()));
        assertThat(image.getWidth()).isEqualTo(32);
        assertThat(image.getHeight()).isEqualTo(24);
        assertThat(JpegValidator.validate(sample.jpeg(), sample.sha256(), 768)).isEqualTo(sample.sha256());
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> JpegValidator.validate(sample.jpeg(), sample.sha256(), 767))
                .isInstanceOf(LabException.class).hasMessageContaining("pixel limit");
    }

    private String create() throws Exception {
        return mvc.perform(post("/api/sessions")).andExpect(status().isCreated()).andReturn()
                .getResponse().getHeader("Location");
    }

    private static MockHttpServletRequestBuilder upload(String session, int sequence, JpegDataset.Sample jpeg) {
        return put(session + "/frames/" + sequence).contentType("image/jpeg").content(jpeg.jpeg())
                .header("X-Frame-Generated-At", NOW.toString()).header("X-Frame-Sha256", jpeg.sha256());
    }

    private static MockHttpServletRequestBuilder capture(String session, int count) {
        return put(session + "/capture-completion").contentType("application/json").content("""
                {"actualGeneratedFrames":%d,"startedAt":"%s","completedAt":"%s"}
                """.formatted(count, NOW, NOW.plusSeconds(7)));
    }

    private static JpegDataset.Sample sample(long seed) throws IOException {
        return JpegDataset.create(32, 24, 0.8f, seed, 1).getFirst();
    }

    private static String mockResult(String session) throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            return client.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + MOCK.port() + "/vision"
                    + session.substring("/api".length()))).build(), HttpResponse.BodyHandlers.ofString()).body();
        }
    }

    private static MockVisionServer startMock() {
        try {
            var settings = MockVisionServer.Settings.parse("--port=0", "--delay-ms=0",
                    "--fault=timeout", "--fault-sequence=3", "--fault-delay-ms=5000");
            var controlled = new MockVisionServer(settings, Clock.systemUTC(), (session, sequence, millis) -> {
                if (sequence == 4) {
                    VISION_ENTERED.countDown();
                    VISION_RELEASE.await(8, TimeUnit.SECONDS);
                } else if (millis >= 5000) {
                    TIMEOUT_RELEASE.await(8, TimeUnit.SECONDS);
                }
            });
            controlled.start();
            return controlled;
        } catch (IOException ex) {
            throw new IllegalStateException(ex);
        }
    }
}
