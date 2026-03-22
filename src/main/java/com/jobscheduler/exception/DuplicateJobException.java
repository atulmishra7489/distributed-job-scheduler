package com.jobscheduler.exception;

/** Thrown when a duplicate job is detected. Mapped to 409 by GlobalExceptionHandler. */
public class DuplicateJobException extends RuntimeException {

    public DuplicateJobException(String message) {
        super(message);
    }
}
