package com.omniguardy.streaminglab.vision.client;

import com.omniguardy.streaminglab.config.LabProperties;
import com.omniguardy.streaminglab.frame.model.FrameMetadata;
import com.omniguardy.streaminglab.vision.dto.VisionResult;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
public class VisionClient implements AutoCloseable {

    private final LabProperties.Vision settings;
    private final HttpClient client;
    private final ThreadPoolExecutor httpWorkers;
    private final Timer elapsed;
    private final Semaphore slots;

    public VisionClient(LabProperties properties, MeterRegistry registry) {
        this.settings = properties.vision();
        int workers = Math.min(8, settings.maxConcurrent());
        this.httpWorkers = new ThreadPoolExecutor(workers, workers, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(128), new ThreadPoolExecutor.CallerRunsPolicy());
        this.client = HttpClient.newBuilder()
                .executor(httpWorkers)
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(settings.connectTimeout())
                .build();
        this.slots = new Semaphore(settings.maxConcurrent());
        this.elapsed = registry.timer("lab.vision.request");
    }

    public VisionResult analyze(FrameMetadata frame, byte[] jpeg) {
        URI uri = settings.baseUrl().resolve("/vision/sessions/" + frame.sessionId() + "/frames/" + frame.sequence());
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(settings.requestTimeout())
                .header("Content-Type", "image/jpeg")
                .header("X-Frame-Sha256", frame.sha256())
                .POST(HttpRequest.BodyPublishers.ofByteArray(jpeg))
                .build();

        // 처리 전략이 바뀌어도 동일한 HTTP 동시 호출 한도를 적용한다.
        if (!slots.tryAcquire()) {
            return new VisionResult(HttpStatus.SERVICE_UNAVAILABLE, "VISION_LIMIT", null);
        }
        long started = System.nanoTime();
        try {
            // 헤더에 담긴 처리 확인값만 읽어 Vision 본문 수신을 기다리지 않는다.
            HttpResponse<InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
            response.body().close();
            if (response.statusCode() == 204 && response.headers().firstValue("X-Processed-Sha256")
                    .filter(frame.sha256()::equals).isPresent()) {
                return VisionResult.success(System.nanoTime() - started);
            }
            String failure = response.statusCode() == 204 ? "VISION_INVALID_RECEIPT" : "VISION_HTTP_" + response.statusCode();
            return error(HttpStatus.BAD_GATEWAY, failure, started);
        } catch (HttpTimeoutException ex) {
            return error(HttpStatus.GATEWAY_TIMEOUT, "VISION_TIMEOUT", started);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return error(HttpStatus.SERVICE_UNAVAILABLE, "VISION_INTERRUPTED", started);
        } catch (IOException ex) {
            return error(HttpStatus.BAD_GATEWAY, "VISION_IO_ERROR", started);
        } finally {
            slots.release();
            elapsed.record(System.nanoTime() - started, TimeUnit.NANOSECONDS);
        }
    }

    @Override
    @PreDestroy
    public void close() {
        client.shutdownNow();
        httpWorkers.shutdownNow();
    }

    private VisionResult error(HttpStatus status, String failure, long started) {
        return new VisionResult(status, failure, System.nanoTime() - started);
    }
}
