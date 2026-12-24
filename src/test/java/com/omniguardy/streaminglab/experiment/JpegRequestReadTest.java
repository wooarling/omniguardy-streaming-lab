package com.omniguardy.streaminglab.experiment;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.omniguardy.streaminglab.api.controller.StreamingController;
import com.omniguardy.streaminglab.api.dto.FrameAck;
import com.omniguardy.streaminglab.config.LabProperties;
import com.omniguardy.streaminglab.config.LabProperties.JpegReadMode;
import com.omniguardy.streaminglab.config.ProcessingProperties;
import com.omniguardy.streaminglab.exception.LabException;
import com.omniguardy.streaminglab.frame.model.JpegValidator;
import com.omniguardy.streaminglab.frame.processing.FrameProcessor;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import com.omniguardy.streaminglab.session.service.SessionService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.http.HttpServletRequest;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.Arrays;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.DelegatingServletInputStream;
import org.springframework.mock.web.MockHttpServletResponse;

class JpegRequestReadTest {

    private static final Duration DURATION = Duration.ofSeconds(1);
    private static final int PIXELS = 32 * 24;
    private final UUID id = UUID.randomUUID();
    private final StreamingSession session = new StreamingSession(id, 30, DURATION, 30, Clock.systemUTC());
    private final FrameProcessor processor = mock(FrameProcessor.class);
    private JpegDataset.Sample sample;

    @BeforeEach
    void createSample() throws IOException {
        sample = JpegDataset.create(32, 24, 0.8f, 42, 1).getFirst();
    }

    @ParameterizedTest
    @EnumSource(JpegReadMode.class)
    void passesIdenticalJpegAndChecksumToProcessing(JpegReadMode mode) throws IOException {
        int length = sample.jpeg().length;
        prepareQueue();
        var response = upload(controller(mode, length + 1, PIXELS), request(length, sample.jpeg()), sample.sha256());
        assertQueuedJpeg(response);
    }

    @ParameterizedTest
    @EnumSource(JpegReadMode.class)
    void acceptsJpegExactlyAtByteLimit(JpegReadMode mode) throws IOException {
        prepareQueue();
        int limit = sample.jpeg().length;
        var response = upload(controller(mode, limit, PIXELS), request(limit, sample.jpeg()), sample.sha256());
        assertQueuedJpeg(response);
    }

    @ParameterizedTest
    @EnumSource(JpegReadMode.class)
    void acceptsUnknownLengthAtLimitAndRejectsOversizedBody(JpegReadMode mode) throws IOException {
        int limit = sample.jpeg().length;
        var controller = controller(mode, limit, PIXELS);
        assertRejected(controller, request(-1, Arrays.copyOf(sample.jpeg(), limit + 1)), sample.sha256(),
                HttpStatus.PAYLOAD_TOO_LARGE, "JPEG_BYTE_LIMIT");
        prepareQueue();
        assertQueuedJpeg(upload(controller, request(-1, sample.jpeg()), sample.sha256()));
    }

    @ParameterizedTest
    @EnumSource(JpegReadMode.class)
    void rejectsOversizedDeclarationBeforeOpeningBody(JpegReadMode mode) throws IOException {
        int limit = sample.jpeg().length;
        var controller = controller(mode, limit, PIXELS);
        for (long length : new long[]{limit + 1L, Long.MAX_VALUE}) {
            var request = request(length, sample.jpeg());
            assertRejected(controller, request, sample.sha256(), HttpStatus.PAYLOAD_TOO_LARGE, "JPEG_BYTE_LIMIT");
            verify(request, never()).getInputStream();
        }
    }

    @Test
    void optimizedReadsPartialChunksAndMakesProgressAfterZeroLengthRead() throws IOException {
        int length = sample.jpeg().length;
        var request = mock(HttpServletRequest.class);
        when(request.getContentLengthLong()).thenReturn((long) length);
        var body = new ByteArrayInputStream(sample.jpeg()) {
            private boolean first = true;

            @Override
            public synchronized int read(byte[] bytes, int offset, int count) {
                if (first) {
                    first = false;
                    return 0;
                }
                return super.read(bytes, offset, Math.min(7, count));
            }
        };
        when(request.getInputStream()).thenReturn(new DelegatingServletInputStream(body));
        prepareQueue();
        assertQueuedJpeg(upload(controller(JpegReadMode.OPTIMIZED, length, PIXELS), request, sample.sha256()));
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 1})
    void optimizedRejectsLengthMismatch(int declaredLengthDelta) throws IOException {
        int length = sample.jpeg().length;
        assertRejected(controller(JpegReadMode.OPTIMIZED, length + 1, PIXELS),
                request(length + declaredLengthDelta, sample.jpeg()), sample.sha256(),
                HttpStatus.BAD_REQUEST, "JPEG_READ_ERROR");
    }

    @Test
    void optimizedRejectsUnexpectedNegativeLength() throws IOException {
        var request = request(Long.MIN_VALUE, sample.jpeg());
        assertRejected(controller(JpegReadMode.OPTIMIZED, sample.jpeg().length, PIXELS), request,
                sample.sha256(), HttpStatus.BAD_REQUEST, "JPEG_READ_ERROR");
        verify(request, never()).getInputStream();
    }

    @Test
    void optimizedRejectsExtraByteAtLimit() throws IOException {
        int limit = sample.jpeg().length;
        assertRejected(controller(JpegReadMode.OPTIMIZED, limit, PIXELS),
                request(limit, Arrays.copyOf(sample.jpeg(), limit + 1)), sample.sha256(),
                HttpStatus.PAYLOAD_TOO_LARGE, "JPEG_BYTE_LIMIT");
    }

    @ParameterizedTest
    @EnumSource(JpegReadMode.class)
    void rejectsInvalidJpegChecksumAndExcessPixelsBeforeReservation(JpegReadMode mode) throws IOException {
        var controller = controller(mode, sample.jpeg().length, PIXELS);
        assertRejected(controller, request(0, new byte[0]), sample.sha256(),
                HttpStatus.UNPROCESSABLE_ENTITY, "INVALID_JPEG");
        assertRejected(controller, request(sample.jpeg().length, sample.jpeg()), "0".repeat(64),
                HttpStatus.UNPROCESSABLE_ENTITY, "CHECKSUM_MISMATCH");
        assertRejected(controller(mode, sample.jpeg().length, PIXELS - 1),
                request(sample.jpeg().length, sample.jpeg()), sample.sha256(),
                HttpStatus.PAYLOAD_TOO_LARGE, "JPEG_PIXEL_LIMIT");
        byte[] undecodable = {(byte) 0xff, (byte) 0xd8, (byte) 0xff, (byte) 0xd9};
        assertRejected(controller, request(undecodable.length, undecodable), JpegValidator.sha256(undecodable),
                HttpStatus.UNPROCESSABLE_ENTITY, "INVALID_JPEG");
    }

    @ParameterizedTest
    @EnumSource(JpegReadMode.class)
    void preservesSafetyStopDuplicateAndConflictHandling(JpegReadMode mode) throws IOException {
        var other = JpegDataset.create(32, 24, 0.8f, 43, 1).getFirst();
        int limit = Math.max(sample.jpeg().length, other.jpeg().length);
        var controller = controller(mode, limit, PIXELS);
        prepareQueue();
        assertThat(upload(controller, request(sample.jpeg().length, sample.jpeg()), sample.sha256())
                .getBody().duplicate()).isFalse();
        when(processor.acceptingFrames()).thenReturn(false);
        var duplicate = upload(controller, request(sample.jpeg().length, sample.jpeg()), sample.sha256());
        assertThat(duplicate.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(duplicate.getBody().duplicate()).isTrue();
        assertThatThrownBy(() -> upload(controller, request(other.jpeg().length, other.jpeg()), other.sha256()))
                .isInstanceOfSatisfying(LabException.class, ex -> {
                    assertThat(ex.status()).isEqualTo(HttpStatus.CONFLICT);
                    assertThat(ex.code()).isEqualTo("CHECKSUM_CONFLICT");
                });
        var request = request(sample.jpeg().length, sample.jpeg());
        assertThatThrownBy(() -> controller.upload(id, 2, "2026-01-01T00:00:00Z", sample.sha256(),
                request, new MockHttpServletResponse()))
                .isInstanceOfSatisfying(LabException.class, ex -> {
                    assertThat(ex.status()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
                    assertThat(ex.code()).isEqualTo("EXPERIMENT_STOPPED");
                });
        verify(request, never()).getInputStream();
        assertQueuedJpeg(duplicate);
        assertThat(session.snapshot().receivedFrames()).isEqualTo(1);
    }

    private StreamingController controller(JpegReadMode mode, int maxBytes, long maxPixels) {
        var sessions = mock(SessionService.class);
        when(sessions.get(id)).thenReturn(session);
        var processing = mock(ProcessingProperties.class);
        when(processing.ackLoss()).thenReturn(new ProcessingProperties.AckLoss(false, null, 0));
        when(processor.acceptingFrames()).thenReturn(true);
        var capture = new LabProperties.Capture(30, DURATION, 30, maxBytes, maxPixels, mode);
        return new StreamingController(sessions, processor, new LabProperties("sync", capture, null, null),
                processing, new SimpleMeterRegistry());
    }

    private void prepareQueue() {
        when(processor.process(same(session), any(), any())).thenAnswer(call ->
                new FrameProcessor.ProcessingResponse(session.queue(1, "MEMORY"), HttpStatus.ACCEPTED));
    }

    private static HttpServletRequest request(long length, byte[] body) throws IOException {
        var request = mock(HttpServletRequest.class);
        when(request.getContentLengthLong()).thenReturn(length);
        when(request.getInputStream()).thenReturn(new DelegatingServletInputStream(new ByteArrayInputStream(body)));
        return request;
    }

    private ResponseEntity<FrameAck> upload(StreamingController controller, HttpServletRequest request,
                                            String checksum) throws IOException {
        return controller.upload(id, 1, "2026-01-01T00:00:00Z", checksum, request, new MockHttpServletResponse());
    }

    private void assertQueuedJpeg(ResponseEntity<FrameAck> response) {
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(response.getHeaders().getFirst("X-Frame-State")).isEqualTo("QUEUED");
        var metadata = response.getBody().frame().metadata();
        assertThat(metadata.sha256()).isEqualTo(sample.sha256());
        assertThat(metadata.size()).isEqualTo(sample.jpeg().length);
        var bytes = ArgumentCaptor.forClass(byte[].class);
        verify(processor).process(same(session), any(), bytes.capture());
        assertThat(bytes.getValue()).containsExactly(sample.jpeg());
    }

    private void assertRejected(StreamingController controller, HttpServletRequest request, String checksum,
                                HttpStatus status, String code) {
        assertThatThrownBy(() -> upload(controller, request, checksum))
                .isInstanceOfSatisfying(LabException.class, ex -> {
                    assertThat(ex.status()).isEqualTo(status);
                    assertThat(ex.code()).isEqualTo(code);
                });
        assertThat(session.snapshot().receivedFrames()).isZero();
        verify(processor, never()).process(any(), any(), any());
    }
}
