/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.MappedFile;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.Maths;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.core.values.TwoLongValue;
import net.openhft.chronicle.wire.Sequence;

import java.lang.ref.WeakReference;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

/**
 * This class encodes and manages the sequence in a Chronicle Queue based on roll cycles.
 * It is responsible for encoding the sequence and position, and handling sequence retrieval.
 */
class RollCycleEncodeSequence implements Sequence {
    // QUEUE-190 keeps full write-position verification opt-in until bounded tail anchors (#1838) land.
    static final String VERIFY_WRITE_POSITION = "chronicle.queue.verifyWritePosition";
    final boolean verifyWritePosition = defaultVerifyWritePosition();

    static boolean defaultVerifyWritePosition() {
        return Jvm.getBoolean(VERIFY_WRITE_POSITION);
    }
    // TODO QUEUE-190: In 2027.x, default verified sparse tail lookup to reader mode after qualifying contended latency.
    static final String SPARSE_TAIL_LOOKUP = "chronicle.queue.sparseTailLookup";
    static final String READER_LOOKUP = "reader";
    private static final int MAX_ANCHOR_CAS_ATTEMPTS = 8;
    private static final AtomicLong MAPPING_ORDER = new AtomicLong();
    private static final AtomicReferenceFieldUpdater<RollCycleEncodeSequence, TailPosition> WRITER_ANCHOR =
            AtomicReferenceFieldUpdater.newUpdater(RollCycleEncodeSequence.class, TailPosition.class, "writerAnchor");
    final boolean indexedTailLookup;
    final boolean readerTailLookup;
    private final boolean writerTailLookup;
    private final TwoLongValue writePositionAndSequence;
    private final int cycleShift;
    private final long sequenceMask;
    private final long positionMask;
    private final long anchorRefreshStep;
    private final long instanceOrder = MAPPING_ORDER.incrementAndGet();
    private volatile TailPosition writerAnchor;
    private MappedFile mappedFile;
    private AtomicReference<TailPosition> queueTail;

    /**
     * Constructs an instance of RollCycleEncodeSequence.
     *
     * @param writePositionAndSequence The value containing both write position and sequence.
     * @param indexCount The number of indices.
     * @param indexSpacing The spacing between indices.
     */
    RollCycleEncodeSequence(LongValue writePositionAndSequence, int indexCount, int indexSpacing) {
        this.cycleShift = Math.max(32, Maths.intLog2(indexCount) * 2 + Maths.intLog2(indexSpacing));
        this.sequenceMask = (1L << cycleShift) - 1;
        this.positionMask = -1L >>> cycleShift;
        this.anchorRefreshStep = (this.positionMask >>> 1) + 1L;
        String lookup = verifyWritePosition ? Jvm.getProperty(SPARSE_TAIL_LOOKUP) : null;
        this.readerTailLookup = READER_LOOKUP.equals(lookup);
        this.writerTailLookup = readerTailLookup || "writer".equals(lookup);
        this.indexedTailLookup = writerTailLookup || "indexed".equals(lookup);
        this.writePositionAndSequence = writePositionAndSequence instanceof TwoLongValue ?
                (TwoLongValue) writePositionAndSequence : null;
    }

    // A queue can reacquire the same mapping through several stores. A replacement
    // file at the same path must establish its own position and sequence.
    static final class TailPosition extends WeakReference<MappedFile> {
        final long position;
        final long sequence;
        final long instanceOrder;

        TailPosition(MappedFile file, long position, long sequence, long instanceOrder) {
            super(file);
            this.position = position;
            this.sequence = sequence;
            this.instanceOrder = instanceOrder;
        }
    }

    void shareTailPosition(MappedFile file, AtomicReference<TailPosition> queueTail) {
        this.mappedFile = file;
        this.queueTail = queueTail;
    }

    void rememberPosition(long position, long sequence) {
        if (queueTail == null || mappedFile == null || position <= positionMask)
            return;
        TailPosition next = null;
        for (int attempt = 0; attempt < MAX_ANCHOR_CAS_ATTEMPTS; attempt++) {
            TailPosition previous = queueTail.get();
            if (previous != null) {
                MappedFile prevFile = previous.get();
                if (prevFile == mappedFile) {
                    // Within one MappedFile mapping, positions are strictly monotonic non-decreasing.
                    if (position <= previous.position || position - previous.position <= anchorRefreshStep)
                        return;
                } else if (prevFile != null && !prevFile.isClosed() && this.instanceOrder < previous.instanceOrder) {
                    // A lagging reader draining an older replaced mapping must never clobber a newer mapping's anchor.
                    return;
                }
            }
            if (next == null)
                next = new TailPosition(mappedFile, position, sequence, instanceOrder);
            if (queueTail.compareAndSet(previous, next))
                return;
        }
    }

    private void rememberWriterPosition(long position, long sequence) {
        if (position <= positionMask)
            return;
        TailPosition next = null;
        for (int attempt = 0; attempt < MAX_ANCHOR_CAS_ATTEMPTS; attempt++) {
            TailPosition previous = this.writerAnchor;
            if (previous != null && (position <= previous.position || position - previous.position <= anchorRefreshStep))
                return;
            if (next == null)
                next = new TailPosition(mappedFile, position, sequence, instanceOrder);
            if (WRITER_ANCHOR.compareAndSet(this, previous, next))
                return;
        }
    }

    /**
     * Sets the sequence value and position in the underlying TwoLongValue.
     *
     * @param sequence The sequence number to set.
     * @param position The position to set.
     */
    @Override
    public void setSequence(long sequence, long position) {
        if (writePositionAndSequence == null)
            return;
        // Publish the immutable full-position anchor before the packed sequence word so concurrent
        // moveToEnd() readers never see an out-of-window position against a stale anchor.
        if (readerTailLookup && queueTail != null) {
            rememberPosition(position, sequence);
        } else if (writerTailLookup && position > positionMask) {
            TailPosition previous = this.writerAnchor;
            if (previous == null || (position > previous.position && position - previous.position > anchorRefreshStep)) {
                rememberWriterPosition(position, sequence);
            }
        }
        long value = toLongValue(position, sequence);
        writePositionAndSequence.setOrderedValue2(value);
    }

    /**
     * Converts the given header number and sequence into an index.
     *
     * @param headerNumber The header number.
     * @param sequence The sequence number.
     * @return The index value.
     */
    @Override
    public long toIndex(long headerNumber, long sequence) {
        long cycle = toLowerBitsWritePosition(headerNumber);
        return toLongValue(cycle, sequence);
    }

    /**
     * gets the sequence for a writePosition
     * <p>
     * This method will only return a valid sequence number of the write position if the write position is the
     * last write position in the queue. YOU CAN NOT USE THIS METHOD TO LOOK UP RANDOM SEQUENCES FOR ANY WRITE POSITION.
     * NOT_FOUND_RETRY will be return if a sequence number can not be found  ( so can retry )
     * or NOT_FOUND when you should not retry
     *
     * @param forWritePosition The write position, expected to be the end of the queue.
     * @return The sequence number or {@link Sequence#NOT_FOUND_RETRY} if the sequence is not found.
     */
    public long getSequence(long forWritePosition) {

        if (writePositionAndSequence == null)
            return Sequence.NOT_FOUND;

        // We only deal with the 2nd long in the TwoLongValue, and we use it to keep track of current position
        // and current sequence. We use the same encoding as index (cycle number is shifted left by cycleShift
        // and sequence number occupied the lower 64-cycleShift bits) but for this use case we mask and shift
        // position into the space used for cycle number.

        // todo optimize the maths in the method below

        final long sequenceValue = this.writePositionAndSequence.getVolatileValue2();
        if (sequenceValue == 0)
            return Sequence.NOT_FOUND;

        long writePositionAsCycle = toLongValue(forWritePosition, 0);
        long lowerBitsOfWp = toLowerBitsWritePosition(writePositionAsCycle);
        final long toLowerBitsWritePosition = toLowerBitsWritePosition(sequenceValue);

        if (lowerBitsOfWp == toLowerBitsWritePosition)
            return toSequenceNumber(sequenceValue);

        return Sequence.NOT_FOUND_RETRY;
    }

    /**
     * The tracker holds only the low position bits. Also check that the writer
     * did not advance between the caller reading the full position and us reading the tracker.
     */
    long getSequenceAt(long position) {
        if (!verifyWritePosition)
            return getSequence(position);
        return getSequenceAt(position, 0, 0);
    }

    long getSequenceAt(long position, long indexedPosition, long indexedSequence) {
        // The tracker's low bits are unique within one position period of the indexed record.
        if (position < indexedPosition)
            return Sequence.NOT_FOUND;
        long sequence = getSequence(position);
        if (sequence == Sequence.NOT_FOUND_RETRY)
            return Sequence.NOT_FOUND_RETRY;
        if (position - indexedPosition > positionMask) {
            if (!writerTailLookup)
                return Sequence.NOT_FOUND;
            TailPosition anchor;
            if (readerTailLookup && queueTail != null) {
                anchor = queueTail.get();
                if (anchor == null || anchor.get() != mappedFile)
                    return Sequence.NOT_FOUND;
            } else {
                anchor = this.writerAnchor;
                if (anchor == null)
                    return Sequence.NOT_FOUND;
            }
            long written = anchor.position;
            if (position < written || position - written > positionMask) {
                if (writePositionAndSequence != null && writePositionAndSequence.getVolatileValue() != position)
                    return Sequence.NOT_FOUND_RETRY;
                return Sequence.NOT_FOUND;
            }
            indexedSequence = Math.max(indexedSequence, anchor.sequence);
        }
        if (sequence >= 0 && sequence < indexedSequence)
            return Sequence.NOT_FOUND;
        if (sequence >= 0 && writePositionAndSequence.getVolatileValue() != position)
            return Sequence.NOT_FOUND_RETRY;
        return sequence;
    }

    /**
     * Combines the cycle and sequence number into a single long value.
     *
     * @param cycle The cycle number.
     * @param sequenceNumber The sequence number.
     * @return The combined long value.
     */
    private long toLongValue(long cycle, long sequenceNumber) {
        return (cycle << cycleShift) + (sequenceNumber & sequenceMask);
    }

    /**
     * Extracts the sequence number from an index.
     *
     * @param index The encoded index.
     * @return The sequence number.
     */
    public long toSequenceNumber(long index) {
        return index & sequenceMask;
    }

    /**
     * Extracts the cycle portion of the index by shifting right.
     *
     * @param index The encoded index.
     * @return The lower bits of the write position.
     */
    private long toLowerBitsWritePosition(long index) {
        return index >>> cycleShift;
    }

    @Override
    public String toString() {
        return "RollCycleEncodeSequence{" +
                "writePositionAndSequence=" + writePositionAndSequence +
                ", cycleShift=" + cycleShift +
                ", sequenceMask=" + sequenceMask +
                '}';
    }
}
