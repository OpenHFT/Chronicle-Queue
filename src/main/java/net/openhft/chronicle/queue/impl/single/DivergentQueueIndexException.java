/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

/**
 * A replication retry could not be verified. Diagnostics omit the payloads.
 */
public class DivergentQueueIndexException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    private final String queuePath;
    private final long index;
    private final long existingLength;
    private final long suppliedLength;
    private final String recordState;

    public DivergentQueueIndexException(String queuePath, long index, long existingLength, long suppliedLength, String recordState) {
        super("Divergent exact-index write rejected: queue=" + (queuePath == null ? "" : queuePath)
                + ", index=0x" + Long.toHexString(index) + ", existing state=" + recordState
                + ", existing length=" + existingLength + ", supplied length=" + suppliedLength
                + difference(existingLength, suppliedLength));
        this.queuePath = queuePath == null ? "" : queuePath;
        this.index = index;
        this.existingLength = existingLength;
        this.suppliedLength = suppliedLength;
        this.recordState = recordState;
    }

    private static String difference(long existing, long supplied) {
        if (existing < 0)
            return "";
        return existing == supplied ? " (same length, different bytes)" : " (length mismatch)";
    }

    public String queuePath() {
        return queuePath;
    }

    public long index() {
        return index;
    }

    /** @return the stored length, or -1 if the record could not be read */
    public long existingLength() {
        return existingLength;
    }

    public long suppliedLength() {
        return suppliedLength;
    }

    public String recordState() {
        return recordState;
    }
}
