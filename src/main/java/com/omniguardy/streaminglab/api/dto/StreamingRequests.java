package com.omniguardy.streaminglab.api.dto;

public final class StreamingRequests {

    private StreamingRequests() {}

    public record CreateSession(Integer targetFps, Long captureDurationMs) {}
}
