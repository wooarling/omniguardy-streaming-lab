package com.omniguardy.streaminglab.frame.processing.async;

import com.omniguardy.streaminglab.frame.model.FrameRecord;
import com.omniguardy.streaminglab.frame.processing.backpressure.DiskSpool;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import java.io.IOException;
import java.util.UUID;

public record QueuedFrame(StreamingSession session, FrameRecord frame, byte[] memory, DiskSpool.FileRef disk) {

    public UUID sessionId() {
        return frame.metadata().sessionId();
    }

    public byte[] readJpeg() throws IOException {
        return memory == null ? disk.read() : memory;
    }

    public void release() {
        if (disk != null) {
            disk.release();
        }
    }
}
