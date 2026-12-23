package com.omniguardy.streaminglab.experiment;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Clock;
import java.time.Instant;
import java.util.EnumMap;
import java.util.Locale;
import java.util.Random;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

public final class MockVisionServer implements AutoCloseable {

    enum Fault { NONE, HTTP_5XX, TIMEOUT, RESPONSE_LOSS }
    enum Outcome { SUCCEEDED, RESPONSE_LOST, HTTP_5XX, INVALID_INPUT, INTERRUPTED, REPLAYED, ALREADY_PROCESSING, CHECKSUM_CONFLICT }
    private enum Claim { OWNER, CACHED, IN_FLIGHT, CONFLICT }

    record Settings(String host, int port, int delayMs, UUID extraSession, int extraDelayMs, int jitterMs, long seed,
                    int maxConcurrent, int maxSessions, int maxFrames, int maxJpegBytes, int retentionSeconds,
                    Fault fault, UUID faultSession, int faultSequence, int faultDelayMs, boolean idempotency) {

        static Settings parse(String... args) {
            Options options = new Options(args);
            var settings = new Settings(options.take("host", "127.0.0.1"), options.integer("port", 8090, 0, 65535),
                    options.integer("delay-ms", 20, 0, 120_000), uuid(options.take("extra-session", "")),
                    options.integer("extra-delay-ms", 0, 0, 120_000),
                    options.integer("jitter-ms", 0, 0, 120_000), options.longValue("seed", 42),
                    options.integer("max-concurrent", 16, 1, 64), options.integer("max-sessions", 32, 1, 128),
                    options.integer("max-frames", 1000, 1, 10_000),
                    options.integer("max-jpeg-bytes", 2_097_152, 4, 8_388_608),
                    options.integer("retention-seconds", 900, 1, 86_400),
                    Fault.valueOf(options.take("fault", "none").replace('-', '_').toUpperCase(Locale.ROOT)),
                    uuid(options.take("fault-session", "")), options.integer("fault-sequence", 0, 0, 10_000),
                    options.integer("fault-delay-ms", 5000, 1, 120_000),
                    options.bool("idempotency", true));
            options.assertConsumed();
            return settings;
        }

        int delay(UUID session, int sequence) {
            // UUID가 매 실행마다 달라져도 같은 Seed와 Sequence에서 같은 변동을 사용한다.
            int jitter = new Random(seed ^ (sequence * 1_000_003L)).nextInt(jitterMs * 2 + 1) - jitterMs;
            return Math.max(0, delayMs + jitter + (session.equals(extraSession) ? extraDelayMs : 0));
        }

        Fault faultFor(UUID session, int sequence) {
            return (faultSession == null || faultSession.equals(session))
                    && (faultSequence == 0 || faultSequence == sequence) ? fault : Fault.NONE;
        }

        private static UUID uuid(String value) {
            return value.isEmpty() ? null : UUID.fromString(value);
        }
    }

    @FunctionalInterface
    interface Delay {
        void sleep(UUID session, int sequence, long millis) throws InterruptedException;
    }

    private final Settings settings;
    private final Clock clock;
    private final Delay delay;
    private final HttpServer server;
    private final ThreadPoolExecutor workers;
    private final ScheduledExecutorService cleanup = Executors.newSingleThreadScheduledExecutor();
    private final ConcurrentHashMap<UUID, SessionLog> logs = new ConcurrentHashMap<>();
    private final Semaphore processingSlots;
    private final Semaphore sessionSlots;
    private final LongAdder requests = new LongAdder();
    private final LongAdder rejectedBeforeLedger = new LongAdder();

    MockVisionServer(Settings settings, Clock clock, Delay delay) throws IOException {
        this.settings = settings;
        this.clock = clock;
        this.delay = delay;
        this.processingSlots = new Semaphore(settings.maxConcurrent());
        this.sessionSlots = new Semaphore(settings.maxSessions());
        this.server = HttpServer.create(new InetSocketAddress(settings.host(), settings.port()), 32);
        int threads = settings.maxConcurrent() + 2;
        // HTTP 디스패치 작업과 실제 Mock 처리 한도를 따로 제한한다.
        this.workers = new ThreadPoolExecutor(threads, threads, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(32), new ThreadPoolExecutor.CallerRunsPolicy());
        server.setExecutor(workers);
        server.createContext("/vision/sessions/", this::handle);
        server.createContext("/vision/status", this::status);
    }

    void start() {
        server.start();
        cleanup.scheduleWithFixedDelay(this::cleanExpired, 30, 30, TimeUnit.SECONDS);
    }

    int port() {
        return server.getAddress().getPort();
    }

    public static void main(String[] args) throws IOException {
        var mock = new MockVisionServer(Settings.parse(args), Clock.systemUTC(), (session, sequence, millis) -> Thread.sleep(millis));
        Runtime.getRuntime().addShutdownHook(new Thread(mock::close, "mock-vision-shutdown"));
        mock.start();
        System.out.printf("Mock Vision listening on port %d%n", mock.port());
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            String[] route = exchange.getRequestURI().getPath().split("/", -1);
            UUID session;
            try {
                session = UUID.fromString(route[3]);
            } catch (IllegalArgumentException | IndexOutOfBoundsException ex) {
                reply(exchange, 400);
                return;
            }
            if (route.length == 4 && exchange.getRequestMethod().equals("GET")) {
                SessionLog log = logs.get(session);
                if (log == null) {
                    reply(exchange, 404);
                } else {
                    byte[] json = log.json(session).getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, json.length);
                    exchange.getResponseBody().write(json);
                }
            } else if (route.length == 6 && route[4].equals("frames") && exchange.getRequestMethod().equals("POST")) {
                int sequence;
                try {
                    sequence = Integer.parseInt(route[5]);
                } catch (NumberFormatException ex) {
                    reply(exchange, 400);
                    return;
                }
                if (sequence < 1 || sequence > settings.maxFrames()) {
                    reply(exchange, 400);
                } else {
                    process(exchange, session, sequence);
                }
            } else {
                reply(exchange, 404);
            }
        }
    }

    private void status(HttpExchange exchange) throws IOException {
        try (exchange) {
            if (!exchange.getRequestMethod().equals("GET")) {
                reply(exchange, 405);
                return;
            }
            String json = """
                    {"requests":%d,"rejectedBeforeLedger":%d,"inFlight":%d,"maxConcurrent":%d,"baseDelayMs":%d,
                     "extraDelayMs":%d,"extraSession":%s,"jitterMs":%d,"fault":"%s"}
                    """.formatted(requests.sum(), rejectedBeforeLedger.sum(),
                    settings.maxConcurrent() - processingSlots.availablePermits(), settings.maxConcurrent(),
                    settings.delayMs(), settings.extraDelayMs(), SessionLog.quoted(settings.extraSession()),
                    settings.jitterMs(), settings.fault());
            byte[] bytes = json.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }

    private void process(HttpExchange exchange, UUID session, int sequence) throws IOException {
        requests.increment();
        if (!processingSlots.tryAcquire()) {
            rejectedBeforeLedger.increment();
            reply(exchange, 503);
            return;
        }
        SessionLog log = null;
        String digest = null;
        Outcome outcome = Outcome.INVALID_INPUT;
        boolean owner = false;
        try {
            log = logs.compute(session, (id, current) -> {
                if (current == null) {
                    if (!sessionSlots.tryAcquire()) {
                        return null;
                    }
                    current = new SessionLog();
                }
                current.begin(sequence);
                return current;
            });
            if (log == null) {
                rejectedBeforeLedger.increment();
                reply(exchange, 503);
                return;
            }
            digest = readDigest(exchange);
            if (digest == null) {
                return;
            }

            if (settings.idempotency()) {
                switch (log.claim(sequence, digest)) {
                    case OWNER -> owner = true;
                    case CACHED -> {
                        outcome = Outcome.REPLAYED;
                        exchange.getResponseHeaders().set("X-Processed-Sha256", digest);
                        reply(exchange, 204);
                        return;
                    }
                    case IN_FLIGHT -> {
                        outcome = Outcome.ALREADY_PROCESSING;
                        reply(exchange, 425);
                        return;
                    }
                    case CONFLICT -> {
                        outcome = Outcome.CHECKSUM_CONFLICT;
                        reply(exchange, 409);
                        return;
                    }
                }
            }
            Fault fault = settings.faultFor(session, sequence);
            long injectedDelay = settings.delay(session, sequence) + (fault == Fault.TIMEOUT ? settings.faultDelayMs() : 0L);
            long began = System.nanoTime();
            try {
                delay.sleep(session, sequence, injectedDelay);
            } finally {
                log.recordAnalysis(sequence, injectedDelay, System.nanoTime() - began);
            }
            outcome = switch (fault) {
                case HTTP_5XX -> Outcome.HTTP_5XX;
                case RESPONSE_LOSS -> Outcome.RESPONSE_LOST;
                default -> Outcome.SUCCEEDED;
            };
            // 응답보다 처리 기록을 먼저 확정한다. 응답 유실과 클라이언트 연결 종료에도 기록은 남는다.
            log.finish(sequence, outcome, digest, clock.instant(), owner);
            log = null;
            if (outcome == Outcome.SUCCEEDED) {
                exchange.getResponseHeaders().set("X-Processed-Sha256", digest);
                reply(exchange, 204);
            } else if (outcome == Outcome.HTTP_5XX) {
                reply(exchange, 500);
            }
            // RESPONSE_LOST는 헤더를 보내지 않고 바깥의 try-with-resources에서 연결을 닫는다.
        } catch (InterruptedException ex) {
            outcome = Outcome.INTERRUPTED;
            Thread.currentThread().interrupt();
            reply(exchange, 503);
        } finally {
            if (log != null) {
                log.finish(sequence, outcome, digest, clock.instant(), owner);
            }
            processingSlots.release();
        }
    }

    private String readDigest(HttpExchange exchange) throws IOException {
        if (!"image/jpeg".equalsIgnoreCase(exchange.getRequestHeaders().getFirst("Content-Type"))) {
            reply(exchange, 415);
            return null;
        }
        byte[] jpeg = exchange.getRequestBody().readNBytes(settings.maxJpegBytes() + 1);
        if (jpeg.length > settings.maxJpegBytes()) {
            reply(exchange, 413);
            return null;
        }
        String digest = Checksums.sha256(jpeg);
        if (jpeg.length < 4 || jpeg[0] != (byte) 0xff || jpeg[1] != (byte) 0xd8
                || jpeg[jpeg.length - 2] != (byte) 0xff || jpeg[jpeg.length - 1] != (byte) 0xd9
                || !digest.equalsIgnoreCase(exchange.getRequestHeaders().getFirst("X-Frame-Sha256"))) {
            reply(exchange, 422);
            return null;
        }
        return digest;
    }

    void cleanExpired() {
        Instant cutoff = clock.instant().minusSeconds(settings.retentionSeconds());
        logs.forEach((id, ignored) -> logs.computeIfPresent(id, (key, log) -> {
            if (log.expired(cutoff)) {
                sessionSlots.release();
                return null;
            }
            return log;
        }));
    }

    private static void reply(HttpExchange exchange, int status) throws IOException {
        exchange.sendResponseHeaders(status, -1);
    }

    @Override
    public void close() {
        cleanup.shutdownNow();
        server.stop(0);
        workers.shutdownNow();
        logs.clear();
    }

    private static final class SessionLog {
        private final TreeMap<Integer, AttemptStats> entries = new TreeMap<>();
        private int active;
        private Instant lastFinished = Instant.MIN;

        synchronized void begin(int sequence) {
            entries.computeIfAbsent(sequence, key -> new AttemptStats()).attempts++;
            active++;
        }

        synchronized Claim claim(int sequence, String digest) {
            // 체크섬 비교와 최초 분석 예약을 같은 세션 락에서 수행한다.
            AttemptStats stats = entries.get(sequence);
            if (stats.checksum != null && !stats.checksum.equals(digest)) {
                return Claim.CONFLICT;
            }
            if (stats.successes() > 0) {
                return Claim.CACHED;
            }
            if (stats.processing) {
                return Claim.IN_FLIGHT;
            }
            stats.checksum = digest;
            stats.processing = true;
            return Claim.OWNER;
        }

        synchronized void finish(int sequence, Outcome outcome, String digest, Instant at, boolean owner) {
            AttemptStats stats = entries.get(sequence);
            if (owner) {
                stats.processing = false;
            }
            stats.outcomes.merge(outcome, 1L, Long::sum);
            stats.lastOutcome = outcome;
            stats.lastDigest = digest;
            stats.lastFinished = at;
            active--;
            lastFinished = at;
        }

        synchronized void recordAnalysis(int sequence, long delayMs, long elapsed) {
            AttemptStats stats = entries.get(sequence);
            stats.analyses++;
            stats.appliedDelayMs = delayMs;
            stats.analysisElapsedNanos = elapsed;
        }

        synchronized boolean expired(Instant cutoff) {
            return active == 0 && !lastFinished.isAfter(cutoff);
        }

        synchronized String json(UUID session) {
            long attempts = entries.values().stream().mapToLong(stats -> stats.attempts).sum();
            long processed = entries.values().stream().filter(stats -> stats.successes() > 0).count();
            StringBuilder json = new StringBuilder().append("{\"sessionId\":\"").append(session)
                    .append("\",\"attempts\":").append(attempts).append(",\"activeAttempts\":").append(active)
                    .append(",\"processedFrames\":").append(processed).append(",\"frames\":[");
            boolean first = true;
            for (var entry : entries.entrySet()) {
                if (!first) {
                    json.append(',');
                }
                first = false;
                AttemptStats stats = entry.getValue();
                json.append("{\"sequence\":").append(entry.getKey()).append(",\"attempts\":").append(stats.attempts)
                        .append(",\"successfulAttempts\":").append(stats.successes())
                        .append(",\"analysisAttempts\":").append(stats.analyses)
                        .append(",\"appliedDelayMs\":").append(quotedNumber(stats.appliedDelayMs))
                        .append(",\"analysisElapsedNanos\":").append(quotedNumber(stats.analysisElapsedNanos))
                        .append(",\"lastOutcome\":").append(quoted(stats.lastOutcome))
                        .append(",\"lastSha256\":").append(quoted(stats.lastDigest))
                        .append(",\"lastFinishedAt\":").append(quoted(stats.lastFinished))
                        .append(",\"outcomes\":{");
                boolean firstOutcome = true;
                for (var count : stats.outcomes.entrySet()) {
                    if (!firstOutcome) {
                        json.append(',');
                    }
                    firstOutcome = false;
                    json.append(quoted(count.getKey())).append(':').append(count.getValue());
                }
                json.append("}}");
            }
            return json.append("]}").toString();
        }

        private static String quotedNumber(Long value) {
            return value == null ? "null" : value.toString();
        }

        private static String quoted(Object value) {
            return value == null ? "null" : "\"" + value + "\"";
        }
    }

    private static final class AttemptStats {
        long attempts;
        long analyses;
        Long appliedDelayMs;
        Long analysisElapsedNanos;
        boolean processing;
        String checksum;
        final EnumMap<Outcome, Long> outcomes = new EnumMap<>(Outcome.class);
        Outcome lastOutcome;
        String lastDigest;
        Instant lastFinished;

        long successes() {
            return outcomes.getOrDefault(Outcome.SUCCEEDED, 0L) + outcomes.getOrDefault(Outcome.RESPONSE_LOST, 0L);
        }
    }
}
