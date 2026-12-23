package com.omniguardy.streaminglab.frame.processing.backpressure;

import com.omniguardy.streaminglab.config.ProcessingProperties.Spool;
import io.micrometer.core.instrument.MeterRegistry;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class DiskSpool implements AutoCloseable {

    public record Usage(int files, long bytes) {}

    public static final class WriteDeadlineException extends IOException {
        public WriteDeadlineException() {
            super("Spool write exceeded its deadline");
        }
    }

    private static final Logger LOG = LoggerFactory.getLogger(DiskSpool.class);
    private static final String UUID_PATTERN = "[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}";
    private final Spool settings;
    private final int sessionMaxFiles;
    private final long sessionMaxBytes;
    private final Path root;
    private final FileChannel channel;
    private final FileLock lease;
    private final MeterRegistry meters;
    private final Map<UUID, Usage> perSession = new HashMap<>();
    private long bytes;
    private int files;
    private int owners;
    private boolean closed;

    public DiskSpool(Spool settings, int sessionMaxFiles, long sessionMaxBytes, MeterRegistry meters) throws IOException {
        this.settings = settings;
        this.sessionMaxFiles = sessionMaxFiles;
        this.sessionMaxBytes = sessionMaxBytes;
        this.meters = meters;
        Files.createDirectories(settings.directory());
        root = settings.directory().toRealPath().resolve("omniguardy-spool-v1");
        if (!Files.exists(root, LinkOption.NOFOLLOW_LINKS)) {
            try {
                Files.createDirectory(root);
            } catch (java.nio.file.FileAlreadyExistsException ignored) {
                // 다른 인스턴스가 동시에 만든 경우에도 아래에서 디렉터리와 락을 검사한다.
            }
        }
        if (!Files.isDirectory(root, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Spool root must be a real directory");
        }
        channel = FileChannel.open(root.resolve(".owner"), StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
        try {
            lease = channel.tryLock();
            if (lease == null) {
                throw new IOException("Spool root is in use");
            }
            recover();
        } catch (OverlappingFileLockException ex) {
            channel.close();
            throw new IOException("Spool root is in use", ex);
        } catch (IOException | RuntimeException ex) {
            channel.close();
            throw ex;
        }
    }

    public FileRef store(UUID session, byte[] jpeg) throws IOException, InterruptedException {
        long deadline = System.nanoTime() + settings.waitTimeout().toNanos();
        if (!reserve(session, jpeg.length, deadline)) {
            return null;
        }
        var ref = new FileRef(session, root.resolve("session-" + session).resolve(UUID.randomUUID() + ".jpg"), jpeg.length);
        try {
            // 디렉터리 생성과 삭제는 삭제 직전의 빈 디렉터리 판정과만 직렬화한다.
            synchronized (this) {
                Path dir = ref.path.getParent();
                if (Files.exists(dir, LinkOption.NOFOLLOW_LINKS)) {
                    if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
                        throw new IOException("Invalid spool session directory");
                    }
                } else {
                    Files.createDirectory(dir);
                }
                Files.createFile(ref.path);
                ref.created = true;
            }
            Files.write(ref.path, jpeg, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
            if (deadline - System.nanoTime() <= 0) {
                throw new WriteDeadlineException();
            }
            return ref;
        } catch (IOException | RuntimeException ex) {
            ref.release();
            throw ex;
        }
    }

    private synchronized boolean reserve(UUID session, int size, long deadline) throws InterruptedException {
        if (size > settings.maxBytes() || size > sessionMaxBytes) {
            return false;
        }
        while (!closed) {
            Usage local = perSession.getOrDefault(session, new Usage(0, 0));
            if (files < settings.maxFiles() && size <= settings.maxBytes() - bytes
                    && local.files() < sessionMaxFiles && size <= sessionMaxBytes - local.bytes()) {
                files++;
                owners++;
                bytes += size;
                perSession.put(session, new Usage(local.files() + 1, local.bytes() + size));
                return true;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                return false;
            }
            TimeUnit.NANOSECONDS.timedWait(this, remaining);
        }
        return false;
    }

    public synchronized Usage usage() {
        return new Usage(files, bytes);
    }

    public final class FileRef {
        private final UUID session;
        private final Path path;
        private final int size;
        private boolean created;
        private boolean released;

        private FileRef(UUID session, Path path, int size) {
            this.session = session;
            this.path = path;
            this.size = size;
        }

        public byte[] read() throws IOException {
            try (InputStream input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
                byte[] payload = input.readNBytes(size + 1);
                if (payload.length != size) {
                    throw new IOException("Spool file size changed");
                }
                return payload;
            }
        }

        public synchronized void release() {
            if (released) {
                return;
            }
            released = true;
            boolean deleted = !created || delete(path, "frame");
            synchronized (DiskSpool.this) {
                if (deleted) {
                    files--;
                    bytes -= size;
                    Usage local = perSession.get(session);
                    if (local.files() == 1) {
                        perSession.remove(session);
                    } else {
                        perSession.put(session, new Usage(local.files() - 1, local.bytes() - size));
                    }
                }
                deleteEmptyDirectory(path.getParent());
                owners--;
                DiskSpool.this.notifyAll();
                releaseLeaseWhenIdle();
            }
        }
    }

    private void recover() throws IOException {
        // 실행 중인 다른 서버가 소유권 락을 갖고 있으면 복구 단계에 진입할 수 없다.
        try (var dirs = Files.newDirectoryStream(root, "session-*")) {
            for (Path dir : dirs) {
                if (!dir.getFileName().toString().matches("session-" + UUID_PATTERN)
                        || !Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                try (var entries = Files.newDirectoryStream(dir, "*.jpg")) {
                    for (Path file : entries) {
                        if (file.getFileName().toString().matches(UUID_PATTERN + "\\.jpg")
                                && Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)
                                && !delete(file, "recovery")) {
                            throw new IOException("Could not recover orphaned JPEG");
                        }
                    }
                }
                deleteEmptyDirectory(dir);
            }
        }
    }

    private boolean delete(Path file, String phase) {
        for (int attempt = 0; attempt <= settings.deleteRetries(); attempt++) {
            try {
                Files.deleteIfExists(file);
                meters.counter("lab.spool.cleanup", "phase", phase, "outcome", "success").increment();
                return true;
            } catch (IOException ex) {
                meters.counter("lab.spool.cleanup", "phase", phase, "outcome", "failure").increment();
                LOG.warn("Spool file deletion failed on attempt {} for {}", attempt + 1, file, ex);
            }
        }
        return false;
    }

    private void deleteEmptyDirectory(Path dir) {
        if (!Files.isDirectory(dir, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try {
            Files.deleteIfExists(dir);
        } catch (DirectoryNotEmptyException ignored) {
            // 같은 세션의 다른 파일이 남아 있으면 마지막 파일 처리 이후 다시 시도한다.
        } catch (IOException ex) {
            LOG.warn("Could not remove empty spool directory {}", dir, ex);
        }
    }

    @Override
    public synchronized void close() {
        closed = true;
        notifyAll();
        releaseLeaseWhenIdle();
    }

    private void releaseLeaseWhenIdle() {
        if (closed && owners == 0 && lease.isValid()) {
            try {
                channel.close();
            } catch (IOException ex) {
                LOG.warn("Could not release spool ownership", ex);
            }
        }
    }
}
