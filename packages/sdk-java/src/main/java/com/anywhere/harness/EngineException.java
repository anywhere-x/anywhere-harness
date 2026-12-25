package com.anywhere.code.harness;

import java.io.IOException;

/** An explicit HTTP rejection. Neither raw engine responses nor request credentials are logged. */
public final class EngineException extends IOException {
    private final int status;
    private final String code;

    EngineException(int status, String code) {
        super("Anywhere Harness: HTTP " + status + " (" + code + ")");
        this.status = status;
        this.code = code;
    }

    public int status() { return status; }
    public String code() { return code; }
}
