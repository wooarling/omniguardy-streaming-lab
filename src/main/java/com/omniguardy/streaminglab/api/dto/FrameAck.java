package com.omniguardy.streaminglab.api.dto;

import com.omniguardy.streaminglab.frame.model.FrameRecord;

public record FrameAck(boolean received, boolean duplicate, FrameRecord frame) {
}
