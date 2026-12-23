package com.omniguardy.streaminglab.experiment;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Phaser;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public final class VirtualCamera {

    private record Settings(URI server, int fps, int durationMs, int sessions, int startIntervalMs,
                            int timeoutMs, int senders, int buffer, int width, int height,
                            float quality, long seed, int samples, Path csvDir) {
        static Settings parse(String[] args) {
            Options options = new Options(args);
            String csv = options.take("csv-dir", "");
            var settings = new Settings(URI.create(options.take("server", "http://127.0.0.1:8080")),
                    options.integer("fps", 30, 1, 240), options.integer("duration-ms", 7000, 1, 600_000),
                    options.integer("sessions", 1, 1, 32), options.integer("start-interval-ms", 0, 0, 60_000),
                    options.integer("timeout-ms", 4000, 1, 120_000), options.integer("max-sends", 8, 1, 64),
                    options.integer("buffer", 64, 1, 10_000),
                    options.integer("width", 640, 1, 1920), options.integer("height", 480, 1, 1080),
                    options.integer("quality", 80, 1, 100) / 100f, options.longValue("seed", 42),
                    options.integer("samples", 8, 1, 32), csv.isEmpty() ? null : Path.of(csv));
            options.assertConsumed();
            if (settings.target() > 10_000 || (long) settings.width * settings.height * settings.samples > 32_000_000) {
                throw new IllegalArgumentException("Capture target or JPEG dataset exceeds the camera's memory guard");
            }
            if (settings.server.getHost() == null || !List.of("http", "https").contains(settings.server.getScheme())) {
                throw new IllegalArgumentException("Use an HTTP(S) server origin");
            }
            return settings;
        }

        int target() {
            return (fps * durationMs + 999) / 1000;
        }
    }

    private static final class FrameSample {
        final int sequence;
        final Instant generatedAt;
        final long queuedAt;
        final long intervalDeviationNs;
        long queueWaitNs = -1;
        long requestElapsedNs = -1;
        int status;
        int queueDepth;
        String outcome = "BUFFER_DROPPED";

        FrameSample(int sequence, Instant generatedAt, long queuedAt, long intervalDeviationNs) {
            this.sequence = sequence;
            this.generatedAt = generatedAt;
            this.queuedAt = queuedAt;
            this.intervalDeviationNs = intervalDeviationNs;
        }
    }

    private final Settings settings;
    private final HttpClient client;
    private final ThreadPoolExecutor httpWorkers;
    private final ScheduledExecutorService captureClock;
    private final ThreadPoolExecutor sendPool;
    private final List<JpegDataset.Sample> dataset;

    private VirtualCamera(Settings settings) throws IOException {
        this.settings = settings;
        this.dataset = JpegDataset.create(settings.width, settings.height, settings.quality, settings.seed, settings.samples);
        int workers = Math.min(8, settings.senders);
        this.httpWorkers = new ThreadPoolExecutor(workers, workers, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(128), new ThreadPoolExecutor.CallerRunsPolicy());
        this.client = HttpClient.newBuilder().executor(httpWorkers).connectTimeout(Duration.ofMillis(settings.timeoutMs))
                .version(HttpClient.Version.HTTP_1_1).build();
        this.captureClock = Executors.newSingleThreadScheduledExecutor();
        this.sendPool = new ThreadPoolExecutor(settings.senders, settings.senders, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(settings.buffer));
    }

    public static void main(String[] args) throws IOException, InterruptedException, ExecutionException {
        Settings settings = Settings.parse(args);
        if (settings.csvDir != null) {
            Files.createDirectories(settings.csvDir);
        }
        new VirtualCamera(settings).run();
    }

    private void run() throws InterruptedException, ExecutionException {
        var lifecycle = Executors.newFixedThreadPool(settings.sessions);
        try {
            List<CompletableFuture<Void>> sessions = new ArrayList<>();
            for (int index = 0; index < settings.sessions; index++) {
                int cameraIndex = index;
                var result = new CompletableFuture<Void>();
                sessions.add(result);
                captureClock.schedule(() -> lifecycle.submit(() -> {
                    try {
                        runSession(cameraIndex);
                        result.complete(null);
                    } catch (Exception ex) {
                        System.err.printf("camera=%d controlError=%s%n", cameraIndex, ex);
                        result.completeExceptionally(ex);
                    }
                }), (long) index * settings.startIntervalMs, TimeUnit.MILLISECONDS);
            }
            CompletableFuture.allOf(sessions.toArray(CompletableFuture[]::new)).get();
        } finally {
            lifecycle.shutdownNow();
            captureClock.shutdownNow();
            sendPool.shutdownNow();
            client.shutdownNow();
            httpWorkers.shutdownNow();
        }
    }

    private void runSession(int index) throws IOException, InterruptedException, ExecutionException, TimeoutException {
        String target = """
                {"targetFps":%d,"captureDurationMs":%d}
                """.formatted(settings.fps, settings.durationMs);
        var created = send(json("/api/sessions", "POST", target));
        requireStatus(created, 201);
        String path = created.headers().firstValue("Location").orElseThrow();

        Capture capture = new Capture(path, index);
        captureClock.execute(capture::start);
        Instant completedAt = capture.completed.get();
        try {
            try {
                String report = """
                        {"actualGeneratedFrames":%d,"startedAt":"%s","completedAt":"%s"}
                        """.formatted(capture.frames.size(), capture.startedAt, completedAt);
                requireStatus(send(json(path + "/capture-completion", "PUT", report)), 200);
            } finally {
                // 대기 작업의 종료를 확인한 뒤에만 요약과 전송 완료를 처리한다.
                capture.pending.awaitAdvanceInterruptibly(capture.pending.arriveAndDeregister());
            }
            requireStatus(send(request(path + "/transmission-completion")
                    .PUT(HttpRequest.BodyPublishers.noBody()).build()), 200);
        } finally {
            if (capture.pending.isTerminated()) {
                capture.printSummary();
            }
        }
    }

    private final class Capture {
        final String path;
        final int index;
        final List<FrameSample> frames = new ArrayList<>();
        final Phaser pending = new Phaser(1);
        final CompletableFuture<Instant> completed = new CompletableFuture<>();
        int queueHighWater;
        long started;
        Instant startedAt;

        Capture(String path, int index) {
            this.path = path;
            this.index = index;
        }

        void start() {
            started = System.nanoTime();
            startedAt = Instant.now();
            tick(0);
        }

        void tick(int slot) {
            try {
                long now = System.nanoTime();
                long elapsed = now - started;
                if (elapsed >= TimeUnit.MILLISECONDS.toNanos(settings.durationMs) || slot >= settings.target()) {
                    completed.complete(Instant.now());
                    return;
                }
                // 스케줄러가 밀린 슬롯은 건너뛰고 실제 생성 프레임에만 연속 번호를 부여한다.
                int currentSlot = Math.max(slot, (int) (elapsed * settings.fps / 1_000_000_000L));
                int sequence = frames.size() + 1;
                long deviation = frames.isEmpty() ? -1 : now - frames.getLast().queuedAt - offset(1);
                var frame = new FrameSample(sequence, Instant.now(), now, deviation);
                frames.add(frame);
                JpegDataset.Sample sample = dataset.get((index + sequence - 1) % dataset.size());
                pending.register();
                try {
                    sendPool.execute(() -> upload(frame, sample));
                } catch (RejectedExecutionException ex) {
                    pending.arriveAndDeregister();
                }
                frame.queueDepth = sendPool.getQueue().size();
                queueHighWater = Math.max(queueHighWater, frame.queueDepth);

                int next = currentSlot + 1;
                long deadline = Math.min(offset(next), TimeUnit.MILLISECONDS.toNanos(settings.durationMs));
                captureClock.schedule(() -> tick(next), Math.max(0, deadline - (System.nanoTime() - started)),
                        TimeUnit.NANOSECONDS);
            } catch (RuntimeException ex) {
                completed.completeExceptionally(ex);
            }
        }

        long offset(int slot) {
            return slot * 1_000_000_000L / settings.fps;
        }

        void upload(FrameSample frame, JpegDataset.Sample sample) {
            long startedSending = System.nanoTime();
            frame.queueWaitNs = startedSending - frame.queuedAt;
            try {
                var response = send(request(path + "/frames/" + frame.sequence)
                        .header("Content-Type", "image/jpeg")
                        .header("X-Frame-Generated-At", frame.generatedAt.toString())
                        .header("X-Frame-Sha256", sample.sha256())
                        .PUT(HttpRequest.BodyPublishers.ofByteArray(sample.jpeg())).build());
                frame.status = response.statusCode();
                frame.outcome = response.statusCode() == 200 ? "SUCCEEDED" : "HTTP_ERROR";
            } catch (InterruptedException ex) {
                frame.outcome = "INTERRUPTED";
                Thread.currentThread().interrupt();
            } catch (ExecutionException | TimeoutException | RuntimeException ex) {
                frame.outcome = ex instanceof TimeoutException || ex.getCause() instanceof java.net.http.HttpTimeoutException
                        ? "TIMEOUT" : "TRANSPORT_ERROR";
            } finally {
                frame.requestElapsedNs = System.nanoTime() - startedSending;
                pending.arriveAndDeregister();
            }
        }

        void printSummary() throws IOException {
            long attempted = frames.stream().filter(frame -> frame.queueWaitNs >= 0).count();
            long succeeded = frames.stream().filter(frame -> "SUCCEEDED".equals(frame.outcome)).count();
            long maxWait = frames.stream().mapToLong(frame -> frame.queueWaitNs).max().orElse(-1);
            double avgWait = frames.stream().mapToLong(frame -> frame.queueWaitNs).filter(n -> n >= 0).average().orElse(-1);
            long maxDeviation = frames.stream().skip(1).mapToLong(frame -> Math.abs(frame.intervalDeviationNs)).max().orElse(-1);
            System.out.printf("camera=%d session=%s target=%d generated=%d unsampled=%d attempted=%d succeeded=%d "
                            + "failed=%d bufferDropped=%d intervalMaxAbsDeviationNs=%d queueMaxWaitNs=%d "
                            + "queueAvgWaitNs=%.0f queueDepthSampleMax=%d%n",
                    index, path, settings.target(), frames.size(), settings.target() - frames.size(), attempted,
                    succeeded, attempted - succeeded, frames.size() - attempted, maxDeviation, maxWait, avgWait,
                    queueHighWater);
            if (settings.csvDir != null) {
                Path file = settings.csvDir.resolve(path.substring(path.lastIndexOf('/') + 1) + ".csv");
                try (var writer = Files.newBufferedWriter(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                    writer.write("sequence,generated_at,interval_deviation_ns,queue_depth_sample,queue_wait_ns,request_ns,http_status,outcome\n");
                    for (FrameSample frame : frames) {
                        writer.write("%d,%s,%d,%d,%d,%d,%d,%s%n".formatted(frame.sequence, frame.generatedAt,
                                frame.intervalDeviationNs, frame.queueDepth, frame.queueWaitNs, frame.requestElapsedNs,
                                frame.status, frame.outcome));
                    }
                }
            }
        }
    }

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(settings.server.resolve(path)).timeout(Duration.ofMillis(settings.timeoutMs));
    }

    private HttpRequest json(String path, String method, String body) {
        return request(path).header("Content-Type", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofString(body)).build();
    }

    private HttpResponse<Void> send(HttpRequest request) throws InterruptedException, ExecutionException, TimeoutException {
        var exchange = client.sendAsync(request, HttpResponse.BodyHandlers.discarding());
        try {
            return exchange.get(settings.timeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException | TimeoutException ex) {
            exchange.cancel(true);
            throw ex;
        }
    }

    private static void requireStatus(HttpResponse<Void> response, int expected) throws IOException {
        if (response.statusCode() != expected) {
            throw new IOException("HTTP " + response.statusCode() + " for " + response.uri());
        }
    }
}
