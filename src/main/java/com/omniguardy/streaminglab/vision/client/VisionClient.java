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
import java.time.Duration;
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
    private final MeterRegistry registry;
    private final Semaphore slots;

    public VisionClient(LabProperties properties, MeterRegistry registry) {
        this.settings = properties.vision();
        this.registry = registry;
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
        registry.gauge("lab.vision.in.flight", this, VisionClient::activeRequests);
    }

    public int activeRequests() {
        return settings.maxConcurrent() - slots.availablePermits();
    }

    public VisionResult analyze(FrameMetadata frame, byte[] jpeg) {
        // 재시도 동안에도 하나의 슬롯을 유지해 전략마다 같은 동시 호출 한도를 적용한다.
        if (!slots.tryAcquire()) {
            return new VisionResult(HttpStatus.SERVICE_UNAVAILABLE, "VISION_LIMIT", null);
        }
        long started = System.nanoTime();
        long budget = settings.retries() == 0 ? settings.requestTimeout().toNanos() : settings.retryTimeout().toNanos();
        String failure = "VISION_TIMEOUT";
        HttpStatus status = HttpStatus.GATEWAY_TIMEOUT;
        boolean uncertain = false;
        try {
            for (int attempt = 0; attempt <= settings.retries(); attempt++) {
                long remaining = budget - (System.nanoTime() - started);
                if (remaining <= 0) {
                    break;
                }
                if (attempt > 0) {
                    registry.counter("lab.vision.retries").increment();
                }
                HttpRequest request = request(frame, jpeg, settings.retries() == 0 ? settings.requestTimeout()
                        : Duration.ofNanos(Math.min(remaining, settings.requestTimeout().toNanos())));
                long requestStarted = System.nanoTime();
                boolean retryable;
                boolean success = false;
                try {
                    HttpResponse<InputStream> response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
                    response.body().close();
                    int code = response.statusCode();
                    if (code == 204 && response.headers().firstValue("X-Processed-Sha256")
                            .filter(frame.sha256()::equals).isPresent()) {
                        success = true;
                        return VisionResult.success(System.nanoTime() - started);
                    }
                    status = HttpStatus.BAD_GATEWAY;
                    failure = code == 204 ? "VISION_INVALID_RECEIPT" : "VISION_HTTP_" + code;
                    uncertain |= code == 204 || code == 425;
                    retryable = code == 425 || code == 429 || code >= 500 && code <= 599;
                } catch (HttpTimeoutException ex) {
                    failure = "VISION_TIMEOUT";
                    status = HttpStatus.GATEWAY_TIMEOUT;
                    uncertain = true;
                    retryable = true;
                } catch (IOException ex) {
                    failure = "VISION_IO_ERROR";
                    status = HttpStatus.BAD_GATEWAY;
                    uncertain = true;
                    retryable = true;
                } finally {
                    if (!success) {
                        registry.counter("lab.vision.http.failure").increment();
                    }
                    elapsed.record(System.nanoTime() - requestStarted, TimeUnit.NANOSECONDS);
                }
                long wait = settings.retryInterval().toNanos();
                if (!retryable || attempt == settings.retries() || budget - (System.nanoTime() - started) <= wait) {
                    break;
                }
                TimeUnit.NANOSECONDS.sleep(wait);
            }
            // 기존 오류 코드는 유지하고, 재시도 이후 결과 미확정도 명시한다.
            return error(status, settings.retries() > 0 && uncertain ? "VISION_UNCERTAIN_" + failure.substring(7) : failure,
                    started);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            return error(HttpStatus.SERVICE_UNAVAILABLE, "VISION_INTERRUPTED", started);
        } finally {
            slots.release();
        }
    }

    private HttpRequest request(FrameMetadata frame, byte[] jpeg, Duration timeout) {
        URI uri = settings.baseUrl().resolve("/vision/sessions/" + frame.sessionId() + "/frames/" + frame.sequence());
        return HttpRequest.newBuilder(uri)
                .timeout(timeout)
                .header("Content-Type", "image/jpeg")
                .header("X-Frame-Sha256", frame.sha256())
                .POST(HttpRequest.BodyPublishers.ofByteArray(jpeg))
                .build();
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
