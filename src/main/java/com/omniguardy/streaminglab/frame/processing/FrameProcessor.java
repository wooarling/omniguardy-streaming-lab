package com.omniguardy.streaminglab.frame.processing;

import com.omniguardy.streaminglab.frame.model.FrameRecord;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import org.springframework.http.HttpStatus;

public interface FrameProcessor {

    ProcessingResponse process(StreamingSession session, FrameRecord frame, byte[] jpeg);

    record ProcessingResponse(FrameRecord frame, HttpStatus responseStatus) {
    }
}
