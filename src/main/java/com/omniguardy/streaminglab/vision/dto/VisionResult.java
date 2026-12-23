package com.omniguardy.streaminglab.vision.dto;

import org.springframework.http.HttpStatus;

public record VisionResult(HttpStatus responseStatus, String failure, Long elapsedNanos) {

    public static VisionResult success(long elapsedNanos) {
        return new VisionResult(HttpStatus.OK, null, elapsedNanos);
    }
}
