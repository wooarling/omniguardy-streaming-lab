package com.omniguardy.streaminglab.experiment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.put;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.omniguardy.streaminglab.StreamingLabApplication;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Clock;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(classes = StreamingLabApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
        "lab.strategy=async-session-fair", "lab.processing.workers=2", "lab.processing.session-in-flight=1",
        "lab.capture.jpeg-read-mode=OPTIMIZED",
        "lab.processing.admission.enabled=true", "lab.processing.admission.max-active-sessions=2",
        "lab.processing.admission.max-heap-percent=100", "lab.processing.safety.max-heap-percent=100",
        "lab.processing.ack-loss.enabled=true", "lab.processing.ack-loss.sequence=1",
        "lab.vision.request-timeout=10s"
})
@AutoConfigureMockMvc
@DirtiesContext
class AsyncStreamingApiTest {

    private static final CountDownLatch SLOW_ENTERED = new CountDownLatch(1);
    private static final CountDownLatch FAST_ENTERED = new CountDownLatch(1);
    private static final CountDownLatch RELEASE = new CountDownLatch(1);
    private static final MockVisionServer MOCK = startMock();

    @Autowired MockMvc mvc;
    @LocalServerPort int port;

    @DynamicPropertySource
    static void vision(DynamicPropertyRegistry registry) {
        registry.add("lab.vision.base-url", () -> "http://127.0.0.1:" + MOCK.port());
    }

    @AfterAll
    static void closeMock() {
        RELEASE.countDown();
        MOCK.close();
    }

    @Test
    void recoversLostAckWhileSlowSessionIsProcessingAndRejectsOnlyNewSession() throws Exception {
        String slow = create();
        String fast = create();
        mvc.perform(post("/api/sessions")).andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("ADMISSION_ACTIVE_SESSIONS"));
        var jpeg = JpegDataset.create(32, 24, 0.8f, 1, 1).getFirst();
        String slowFrame = slow + "/frames/1";
        try {
            try (var wire = HttpClient.newHttpClient()) {
                var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + slowFrame))
                        .timeout(Duration.ofSeconds(3)).header("Content-Type", "image/jpeg")
                        .header("X-Frame-Generated-At", "2026-01-01T00:00:00Z")
                        .header("X-Frame-Sha256", jpeg.sha256())
                        .PUT(HttpRequest.BodyPublishers.ofByteArray(jpeg.jpeg())).build();
                var exchange = wire.sendAsync(request, HttpResponse.BodyHandlers.ofString());
                try {
                    org.assertj.core.api.Assertions.assertThatThrownBy(() -> exchange.get(5, TimeUnit.SECONDS))
                            .hasCauseInstanceOf(IOException.class);
                } finally {
                    exchange.cancel(true);
                }
            }
            assertThat(SLOW_ENTERED.await(5, TimeUnit.SECONDS)).isTrue();
            mvc.perform(upload(slowFrame, jpeg)).andExpect(status().isAccepted())
                    .andExpect(jsonPath("$.duplicate").value(true))
                    .andExpect(jsonPath("$.frame.state").value("PROCESSING"));
            mvc.perform(put(slow + "/capture-completion").contentType("application/json").content("""
                    {"actualGeneratedFrames":1,"startedAt":"2026-01-01T00:00:00Z","completedAt":"2026-01-01T00:00:07Z"}
                    """)).andExpect(status().isOk());
            mvc.perform(put(slow + "/transmission-completion")).andExpect(status().isOk())
                    .andExpect(jsonPath("$.state").value("FINALIZING"));
            mvc.perform(upload(fast + "/frames/2", jpeg)).andExpect(status().isAccepted())
                    .andExpect(jsonPath("$.frame.state").value("QUEUED"));
            assertThat(FAST_ENTERED.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            RELEASE.countDown();
        }
    }

    @Test
    void publishesOnlyStreamingEndpointsAndBinaryRequestInOpenApi() throws Exception {
        var json = mvc.perform(get("/v3/api-docs")).andExpect(status().isOk())
                .andExpect(jsonPath("$.openapi").exists()).andReturn().getResponse().getContentAsString();
        assertThat(json).contains("/api/sessions/{id}/frames/{sequence}", "/api/sessions/processing",
                "/api/sessions/{id}/capture-completion", "image/jpeg", "\"binary\"",
                "QUEUE_DROPPED", "ADMISSION_ACTIVE_SESSIONS", "X-Lab-Session-Class", "serverElapsedNanos")
                .doesNotContain("/actuator", "/vision/sessions");
        mvc.perform(get("/swagger-ui/index.html")).andExpect(status().isOk());
    }

    private String create() throws Exception {
        return mvc.perform(post("/api/sessions")).andExpect(status().isCreated())
                .andReturn().getResponse().getHeader("Location");
    }

    private static org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder upload(
            String url, JpegDataset.Sample jpeg) {
        return put(url).contentType("image/jpeg").content(jpeg.jpeg())
                .header("X-Frame-Generated-At", "2026-01-01T00:00:00Z").header("X-Frame-Sha256", jpeg.sha256());
    }

    private static MockVisionServer startMock() {
        try {
            var mock = new MockVisionServer(MockVisionServer.Settings.parse("--port=0"), Clock.systemUTC(),
                    (session, sequence, millis) -> {
                        if (sequence == 1) {
                            SLOW_ENTERED.countDown();
                            RELEASE.await(10, TimeUnit.SECONDS);
                        } else {
                            FAST_ENTERED.countDown();
                        }
                    });
            mock.start();
            return mock;
        } catch (IOException ex) {
            throw new IllegalStateException(ex);
        }
    }
}
