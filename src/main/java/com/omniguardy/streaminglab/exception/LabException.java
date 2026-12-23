package com.omniguardy.streaminglab.exception;

import org.springframework.http.HttpStatus;

public class LabException extends RuntimeException {

    private final HttpStatus status;
    private final String code;

    public LabException(HttpStatus status, String code, String message) {
        super(message);
        this.status = status;
        this.code = code;
    }

    public HttpStatus status() {
        return status;
    }

    public String code() {
        return code;
    }
}
