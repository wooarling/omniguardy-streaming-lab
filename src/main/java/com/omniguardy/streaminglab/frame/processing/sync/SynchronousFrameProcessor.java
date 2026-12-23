package com.omniguardy.streaminglab.frame.processing.sync;

import com.omniguardy.streaminglab.frame.model.FrameRecord;
import com.omniguardy.streaminglab.frame.processing.FrameProcessor;
import com.omniguardy.streaminglab.frame.processing.ProcessingStatus;
import com.omniguardy.streaminglab.session.model.StreamingSession;
import com.omniguardy.streaminglab.vision.client.VisionClient;
import com.omniguardy.streaminglab.vision.dto.VisionResult;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.concurrent.TimeUnit;

public class SynchronousFrameProcessor implements FrameProcessor {

    private final VisionClient vision;
    private final Timer endToEnd;
    private final MeterRegistry meters;

    public SynchronousFrameProcessor(VisionClient vision, MeterRegistry meters) {
        this.vision = vision;
        this.meters = meters;
        this.endToEnd = meters.timer("lab.frame.end.to.end");
    }

    @Override
    public ProcessingStatus status() {
        return ProcessingStatus.sync(vision.activeRequests());
    }

    @Override
    public ProcessingResponse process(StreamingSession session, FrameRecord frame, byte[] jpeg) {
        // 세션 락은 시작과 종료 상태 갱신에만 사용한다. HTTP 대기 동안 다른 프레임도 진행할 수 있다.
        FrameRecord started = session.startAnalysis(frame.metadata().sequence());
        if (started.queueWaitNanos() != null) {
            meters.timer("lab.frame.queue.wait").record(Math.max(0, started.queueWaitNanos()), TimeUnit.NANOSECONDS);
        }
        VisionResult result;
        try {
            result = vision.analyze(frame.metadata(), jpeg);
        } catch (RuntimeException ex) {
            complete(session, frame, "PROCESSOR_ERROR", null);
            throw ex;
        }
        return new ProcessingResponse(complete(session, frame, result.failure(), result.elapsedNanos()),
                result.responseStatus());
    }

    private FrameRecord complete(StreamingSession session, FrameRecord frame, String failure, Long elapsed) {
        var result = session.finishAnalysis(frame.metadata().sequence(), failure, elapsed);
        meters.counter("lab.frame.analysis", "outcome", failure == null ? "success" : "failure").increment();
        endToEnd.record(Math.max(0, result.endToEndNanos()), TimeUnit.NANOSECONDS);
        return result;
    }
}
