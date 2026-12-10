/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import org.jetbrains.annotations.NotNull;

/**
 * Thrown by strict exact-index writes ({@link StoreAppender#writeBytesStrict(long, net.openhft.chronicle.bytes.BytesStore)})
 * when the requested index is already occupied by a record whose length or bytes differ from the supplied payload.
 * <p>
 * QUEUE-205 (CRITICAL-1): the non-strict {@code writeBytes(long, BytesStore)} contract logs a warning, keeps the
 * authoritative existing record and returns normally, which lets a replication sink acknowledge an index whose bytes
 * diverge from the source. Strict mode fails closed instead so the caller can halt replication and never acknowledge.
 * <p>
 * The message deliberately carries only queue/index/length context and never the payload bytes, so application data
 * cannot leak into diagnostics.
 */
public class DivergentQueueIndexException extends IllegalStateException {
    private static final long serialVersionUID = 1L;

    private final transient String queuePath;
    private final long index;
    private final long existingLength;
    private final long suppliedLength;
    private final String recordState;

    public DivergentQueueIndexException(@NotNull final String queuePath,
                                        final long index,
                                        final long existingLength,
                                        final long suppliedLength,
                                        @NotNull final String recordState) {
        super("Divergent exact-index write rejected: queue=" + (queuePath != null ? queuePath : "")
                + ", index=0x" + Long.toHexString(index)
                + (existingLength < 0
                ? ", existing state=" + recordState
                : ", existing " + recordState + " length=" + existingLength)
                + ", supplied length=" + suppliedLength
                + (existingLength < 0
                ? ""
                : (existingLength == suppliedLength ? " (same length, different bytes)" : " (length mismatch)")));
        this.queuePath = queuePath != null ? queuePath : "";
        this.index = index;
        this.existingLength = existingLength;
        this.suppliedLength = suppliedLength;
        this.recordState = recordState;
    }

    /**
     * @return the queue directory path
     */
    public String queuePath() {
        return queuePath;
    }

    /**
     * @return the occupied index at which the divergence was detected
     */
    public long index() {
        return index;
    }

    /**
     * @return the length of the authoritative record already stored at {@link #index()}, or -1 if it could not be read
     */
    public long existingLength() {
        return existingLength;
    }

    /**
     * @return the length of the rejected supplied payload
     */
    public long suppliedLength() {
        return suppliedLength;
    }

    /**
     * @return "published", "ready" or "unverifiable" describing the existing record state
     */
    public String recordState() {
        return recordState;
    }
}
