package com.omniguardy.streaminglab.frame.processing.sync;

import com.omniguardy.streaminglab.frame.model.FrameRecord;
import com.omniguardy.streaminglab.frame.processing.FrameProcessor;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import com.omniguardy.streaminglab.vision.client.VisionClient;
import com.omniguardy.streaminglab.vision.dto.VisionResult;
import org.springframework.stereotype.Component;

@Component
public class SynchronousFrameProcessor implements FrameProcessor {

    private final VisionClient vision;
    public SynchronousFrameProcessor(VisionClient vision) {
        this.vision = vision;
    }

    @Override
    public ProcessingResponse process(StreamingSession session, FrameRecord frame, byte[] jpeg) {
        int sequence = frame.metadata().sequence();
        // 세션 락은 시작과 종료 상태 갱신에만 사용한다. HTTP 대기 동안 다른 프레임도 진행할 수 있다.
        session.startAnalysis(sequence);
        VisionResult result;
        try {
            result = vision.analyze(frame.metadata(), jpeg);
        } catch (RuntimeException ex) {
            session.finishAnalysis(sequence, "PROCESSOR_ERROR", null);
            throw ex;
        }
        return new ProcessingResponse(session.finishAnalysis(sequence, result.failure(), result.elapsedNanos()),
                result.responseStatus());
    }
}
