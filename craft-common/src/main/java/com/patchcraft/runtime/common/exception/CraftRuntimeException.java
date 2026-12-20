package com.patchcraft.runtime.common.exception;

public class CraftRuntimeException extends RuntimeException {
    public CraftRuntimeException(String message) {
        super(message);
    }

    public CraftRuntimeException(String message, Throwable cause) {
        super(message, cause);
    }
}
