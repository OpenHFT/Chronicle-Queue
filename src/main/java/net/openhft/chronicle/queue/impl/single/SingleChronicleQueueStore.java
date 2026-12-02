/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.bytes.BytesUtil;
import net.openhft.chronicle.bytes.MappedBytes;
import net.openhft.chronicle.bytes.MappedFile;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.Maths;
import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.annotation.UsedViaReflection;
import net.openhft.chronicle.core.io.AbstractCloseable;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.io.ReferenceOwner;
import net.openhft.chronicle.core.pool.ClassAliasPool;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.core.values.TwoLongValue;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.RollCycle;
import net.openhft.chronicle.queue.impl.ExcerptContext;
import net.openhft.chronicle.queue.impl.WireStore;
import net.openhft.chronicle.wire.*;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.*;
import java.nio.channels.FileChannel;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * The SingleChronicleQueueStore class represents a store for Chronicle Queue.
 * It is responsible for maintaining the indexed write position, sequence, and mapping
 * the file to memory using {@link MappedBytes}. It handles reading and writing data in
 * a queue and supports efficient roll cycles and indexing.
 */
public class SingleChronicleQueueStore extends AbstractCloseable implements WireStore {
    // TODO QUEUE-168: Enable eligible non-Windows roll truncation by default in 2027.x only after
    // mixed-version readers, writers and pretouchers are qualified against shortened files.
    static final String TRUNCATE_COMPLETED_ROLLS = "chronicle.queue.truncateCompletedRolls";


    static {
        ClassAliasPool.CLASS_ALIASES.addAlias(SCQIndexing.class);
    }

    @NotNull
    final SCQIndexing indexing;
    // retains the MappedBytes used by the MappedFile
    @NotNull
    private final LongValue writePosition;
    @NotNull
    private final MappedBytes mappedBytes;
    @NotNull
    private final MappedFile mappedFile;
    private final int dataVersion;
    @NotNull
    private final transient RollCycleEncodeSequence sequence;

    private int cycle;

    /**
     * Constructor used by {@link net.openhft.chronicle.wire.Demarshallable} to create an instance of SingleChronicleQueueStore
     * from a wire input. This constructor is used during deserialization.
     *
     * @param wire the wire input to read from
     */
    @UsedViaReflection
    @SuppressWarnings("this-escape")
    private SingleChronicleQueueStore(@NotNull WireIn wire) {
        boolean failed = true;

        try {
            writePosition = loadWritePosition(wire);
            this.mappedBytes = (MappedBytes) wire.bytes();
            this.mappedFile = mappedBytes.mappedFile();
            mappedFile.reserve(this);
            this.indexing = Objects.requireNonNull(wire.read(MetaDataField.indexing).typedMarshallable());
            this.indexing.writePosition = writePosition;
            this.sequence = new RollCycleEncodeSequence(writePosition, indexing.indexCount(), indexing.indexSpacing());
            this.indexing.sequence = sequence;
            final String fieldName = wire.readEvent(String.class);
            int version = 0;

            // Should cover fieldless and normal binary
            if (fieldName == null || MetaDataField.dataFormat.name().equals(fieldName))
                version = wire.getValueIn().int32();
            else
                Jvm.warn().on(getClass(), "Unexpected field " + fieldName);
            this.dataVersion = version > 1 ? 0 : version;

            singleThreadedCheckDisabled(true);
            failed = false;
        } finally {
            if (failed)
                close();
        }
    }

    /**
     * Constructs a new SingleChronicleQueueStore instance.
     * This constructor is used for creating a new queue store from scratch.
     *
     * @param rollCycle    the roll cycle configuration for the store
     * @param wireType     the wire type used for serialization
     * @param mappedBytes  the mapped bytes for memory mapping the data store file
     * @param indexCount   the number of entries in each index
     * @param indexSpacing the spacing between indexed entries
     */
    @SuppressWarnings("this-escape")
    public SingleChronicleQueueStore(@NotNull RollCycle rollCycle,
                                     @NotNull final WireType wireType,
                                     @NotNull MappedBytes mappedBytes,
                                     int indexCount,
                                     int indexSpacing) {
        this.mappedBytes = mappedBytes;
        this.mappedFile = mappedBytes.mappedFile();
        mappedFile.reserve(this);
        indexCount = Maths.nextPower2(indexCount, 8);
        indexSpacing = Maths.nextPower2(indexSpacing, 1);

        this.indexing = new SCQIndexing(wireType, indexCount, indexSpacing);
        this.indexing.writePosition = this.writePosition = wireType.newTwoLongReference().get();
        this.indexing.sequence = this.sequence = new RollCycleEncodeSequence(writePosition,
                rollCycle.defaultIndexCount(),
                rollCycle.defaultIndexSpacing());
        this.dataVersion = 1;

        singleThreadedCheckDisabled(true);
    }

    /**
     * Dumps the contents of a Chronicle Queue directory to a string for debugging.
     *
     * @param directoryFilePath the path to the directory to dump
     * @return the dumped contents as a string
     */
    @NotNull
    public static String dump(@NotNull String directoryFilePath) {
        return ChronicleQueue.singleBuilder(directoryFilePath).build().dump();
    }

    /**
     * Binds a value to the wire output for either int64 or int128, depending on the value type.
     *
     * @param wireOut the wire output to write to
     * @param value   the value to bind
     * @return the updated wire output
     */
    private static WireOut intForBinding(ValueOut wireOut, final LongValue value) {
        return value instanceof TwoLongValue ?
                wireOut.int128forBinding(0L, 0L, (TwoLongValue) value) :
                wireOut.int64forBinding(0L, value);

    }

    /**
     * Loads the write position from the wire input. Depending on the encoding, this could
     * be a single long value or an array of two long values.
     *
     * @param wire the wire input to read from
     * @return the loaded write position
     */
    private LongValue loadWritePosition(@NotNull WireIn wire) {

        final ValueIn read = wire.read(MetaDataField.writePosition);

        final int code;
        final long start = wire.bytes().readPosition();

        try {
            wire.consumePadding();
            code = wire.bytes().uncheckedReadUnsignedByte();
        } finally {
            wire.bytes().readPosition(start);
        }

        // Check if the write position is encoded as a two-long array
        if (code == BinaryWireCode.I64_ARRAY) {
            TwoLongValue result = wire.newTwoLongReference();
            // when the write position is and array it also encodes the sequence number in the write position as the second long value
            read.int128(result);
            return result;
        }

        // Otherwise, treat it as a single long value
        final LongValue result = wire.newLongReference();
        read.int64(result);
        return result;

    }

    /**
     * Returns the file associated with the store.
     *
     * @return the file used by the queue store
     */
    @NotNull
    @Override
    public File file() {
        return mappedFile.file();
    }

    /**
     * Dumps the contents of the queue using the specified {@link WireType}.
     * This method provides a detailed string representation of the queue's contents.
     *
     * @param wireType the {@link WireType} used to interpret the contents of the queue
     * @return a string representing the dumped contents of the queue
     */
    @Override
    public String dump(WireType wireType) {
        return dump(wireType, false);
    }

    /**
     * Dumps the contents of the queue using the specified {@link WireType}, with an option to abbreviate.
     *
     * @param wireType the {@link WireType} used to interpret the contents of the queue
     * @param abbrev   whether to abbreviate the dumped contents
     * @return a string representing the dumped contents of the queue
     */
    private String dump(WireType wireType, boolean abbrev) {
        try (MappedBytes bytes = MappedBytes.mappedBytes(mappedFile)) {
            bytes.readLimit(bytes.realCapacity());
            final Wire w = wireType.apply(bytes);
            w.usePadding(dataVersion > 0);
            return Wires.fromSizePrefixedBlobs(w, abbrev);
        }
    }

    /**
     * Dumps the header of the queue. This is useful for examining metadata about the queue.
     *
     * @return a string representing the dumped header contents of the queue
     */
    @Override
    public String dumpHeader() {
        try (MappedBytes bytes = MappedBytes.mappedBytes(mappedFile)) {
            int size = bytes.readInt(0);
            if (!Wires.isReady(size))
                return "not ready";
            bytes.readLimit(Wires.lengthOf(size) + 4L);
            return Wires.fromSizePrefixedBlobs(bytes);
        }
    }

    /**
     * Retrieves the current write position in the queue.
     *
     * @return the current volatile write position
     */
    @Override
    public long writePosition() {
        return this.writePosition.getVolatileValue();
    }

    /**
     * Sets the write position to the specified value. Ensures that the position is valid.
     *
     * @param position the new write position to set
     * @return the current instance of {@link WireStore}
     */
    @NotNull
    @Override
    public WireStore writePosition(long position) {
        throwExceptionIfClosed();

        // A document may occupy the rest of the previous header's chunk and its overlap.
        assert position - writePosition.getVolatileValue() <= mappedFile.chunkSize() + mappedFile.overlapSize();
        writePosition.setMaxValue(position);
        return this;
    }

    /**
     * Moves the excerpt context to the specified index for reading.
     *
     * @param ec    the excerpt context to navigate
     * @param index the index to move to for reading
     * @return the result of the scan, indicating whether the index was found
     */
    @NotNull
    @Override
    public ScanResult moveToIndexForRead(@NotNull ExcerptContext ec, long index) {
        throwExceptionIfClosed();

        try {
            return indexing.moveToIndex(ec, index);
        } catch (@NotNull UnrecoverableTimeoutException e) {
            return ScanResult.NOT_REACHED;
        }
    }

    /**
     * Moves the excerpt context to the start of the queue for reading.
     *
     * @param ec the data structure we are navigating
     * @return whether the index was found for reading.
     */
    @Nullable
    @Override
    public ScanResult moveToStartForRead(@NotNull ExcerptContext ec) {
        throwExceptionIfClosed();

        Wire wire = ec.wire();
        wire.bytes().readPositionUnlimited(0);

        try {
            final WireIn.HeaderType headerType = wire.readDataHeader(true);
            switch (headerType) {
                case DATA:
                case META_DATA:
                    return ScanResult.FOUND;
                case NONE:
                    return ScanResult.NOT_REACHED;
                case EOF:
                    return ScanResult.END_OF_FILE;
                default:
                    throw new AssertionError("headerType=" + headerType);
            }
        } catch (EOFException eof) {
            return ScanResult.END_OF_FILE;
        }
    }

    /**
     * Moves the wire to the end of the queue for reading.
     *
     * @param w the wire to navigate
     * @return the index at the end of the queue
     */
    @Override
    public long moveToEndForRead(@NotNull Wire w) {
        throwExceptionIfClosed();

        return indexing.moveToEnd(w);
    }

    /**
     * Handles the cleanup and closure of resources, ensuring that write position, indexing, and mapped file resources
     * are properly released. This method is called when the store is being closed.
     */
    @Override
    protected void performClose() {
        Closeable.closeQuietly(writePosition);
        Closeable.closeQuietly(indexing);

        // this can be null if we're partially initialised
        if (mappedBytes != null) {
            mappedBytes.release(INIT);
            try {
                mappedFile.release(this);
            } catch (IllegalStateException e) {
                Jvm.warn().on(getClass(), "trouble releasing " + mappedFile, e);
            }
        }
    }

    /**
     * Creates and returns a new instance of {@link MappedBytes}. Each instance of the tailer or appender
     * can be at different positions, so a fresh instance is returned.
     *
     * @return a new instance of {@link MappedBytes} for the mapped file
     */
    @NotNull
    @Override
    public MappedBytes bytes() {
        throwExceptionIfClosed();

        final MappedBytes mbytes = MappedBytes.mappedBytes(mappedFile);
        mbytes.singleThreadedCheckDisabled(true);
        return mbytes;
    }

    /**
     * Retrieves the sequence number corresponding to the given position in the {@link ExcerptContext}.
     *
     * @param ec        the excerpt context for reading
     * @param position  the position to find the sequence number for
     * @param inclusive whether the position should be inclusive
     * @return the sequence number at the given position
     * @throws StreamCorruptedException if the stream is corrupted
     */
    @Override
    public long sequenceForPosition(@NotNull final ExcerptContext ec, final long position, boolean inclusive) throws StreamCorruptedException {
        throwExceptionIfClosed();

        return indexing.sequenceForPosition(ec, position, inclusive);
    }

    /**
     * Retrieves the last sequence number in the given {@link ExcerptContext}.
     *
     * @param ec the excerpt context for reading
     * @return the last sequence number
     * @throws StreamCorruptedException if the stream is corrupted
     */
    public long lastSequenceNumber(@NotNull ExcerptContext ec) throws StreamCorruptedException {
        throwExceptionIfClosedInSetter();
        //! A positioned appender already has an index view. Asking its public accessor here bypasses
        //! the internal path used by #1746 and rejects writes through a context listener's supplied writer.
        //! ContextListenerCoreTest#writesContextBeforeDataAndAllowsRetainingWriter fails in that combination;
        //! WrappedSequenceLookupTest still covers the separate unpositioned-tailer fallback below.
        if (!sequence.verifyWritePosition || ec instanceof StoreAppender || ec.wireForIndex() != null)
            return indexing.lastSequenceNumber(ec);

        // An unpositioned tailer has no wire of its own for reading the committed suffix.
        long position = writePosition();
        if (position == 0)
            return -1;
        long tracked = sequence.getSequenceAt(position);
        if (tracked < 0) {
            position = 0;
            tracked = 0;
        }
        try (MappedBytes bytes = MappedBytes.mappedBytes(mappedFile)) {
            Wire wire = WireType.BINARY.apply(bytes);
            wire.usePadding(dataVersion > 0);
            return indexing.linearScanByPosition(wire, Long.MAX_VALUE, tracked, position, true);
        } catch (EOFException e) {
            throw new UncheckedIOException(e);
        }
    }

    long lastPublishedSequenceNumber(Wire wire) {
        throwExceptionIfClosedInSetter();
        final long publishedPosition = writePosition.getVolatileValue();
        //! InternalAppenderWriteBytesTest#exactBackfillFindsEofInEmptySealedCycle requires zero to mean that no data
        //! sequence has been published even when metadata and EOF follow the store header. Scanning position zero as
        //! application data would invent a published boundary and reject the valid sequence-zero recovery as old.
        if (publishedPosition == 0)
            return -1;

        //! StoreAppenderTest#sameCycleGapDoesNotPublishReadyCrashRecord,
        //! #publishedDuplicateDoesNotAdoptLaterReadyCrashRecord,
        //! #exactPreflightScansPublishedBoundaryWhenEncodedSequenceWasLost and
        //! #exactPreflightRejectsStaleAliasingEncodedSequence require preflight to derive the sequence from the full
        //! published position without repairing sparse indexes. RollCycleEncodeSequence retains only low position
        //! bits, so a stale pre-crash pair can alias a later write position and falsely report an earlier sequence;
        //! accepting that fast path rejects the true exact-next index as a gap. The sparse index bounds this
        //! exact-only physical scan, while disabling its last-position shortcut makes it read-only and independent
        //! of the lossy pair.
        try {
            return indexing.sequenceForPositionWithoutSequenceShortcut(wire, publishedPosition, true);
        } catch (StreamCorruptedException e) {
            throw Jvm.rethrow(e);
        }
    }

    /**
     * Returns a string representation of the store's current state, including details about indexing,
     * write position, mapped file, and whether the store is closed.
     *
     * @return a string representation of the store
     */
    @NotNull
    @Override
    public String toString() {
        return "SingleChronicleQueueStore{" +
                "indexing=" + indexing +
                ", writePosition/seq=" + writePosition +
                ", mappedFile=" + mappedFile +
                ", isClosed=" + isClosed() +
                '}';
    }

    // Marshalling
    /**
     * Writes the current state of the store to the given {@link WireOut}.
     * This includes the write position, indexing, and data format version.
     *
     * @param wire the wire to write to
     */
    @Override
    public void writeMarshallable(@NotNull WireOut wire) {

        ValueOut wireOut = wire.write(MetaDataField.writePosition);
        intForBinding(wireOut, writePosition)
                .write(MetaDataField.indexing).typedMarshallable(this.indexing)
                .write(MetaDataField.dataFormat).int32(dataVersion);
    }

    /**
     * Initializes the index in the given {@link Wire}.
     *
     * @param wire the wire to initialize the index in
     */
    @Override
    public void initIndex(@NotNull Wire wire) {
        throwExceptionIfClosedInSetter();

        try {
            indexing.initIndex(wire);
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        }
    }

    /**
     * Determines if the given index is valid and can be indexed.
     *
     * @param index the index to check
     * @return true if the index is indexable, false otherwise
     */
    @Override
    public boolean indexable(long index) {
        return indexing.indexable(index);
    }

    /**
     * Sets the position for the given sequence number in the {@link ExcerptContext}.
     *
     * @param ec             the excerpt context for reading
     * @param sequenceNumber the sequence number to set the position for
     * @param position       the position to set
     * @throws StreamCorruptedException if the stream is corrupted
     */
    @Override
    public void setPositionForSequenceNumber(@NotNull final ExcerptContext ec,
                                             long sequenceNumber,
                                             long position) throws StreamCorruptedException {
        throwExceptionIfClosedInSetter();

        sequence.setSequence(sequenceNumber, position);

        long nextSequence = indexing.nextEntryToBeIndexed();
        if (nextSequence > sequenceNumber)
            return;

        indexing.setPositionForSequenceNumber(ec, sequenceNumber, position);

    }

    /**
     * Performs a linear scan from a known index to another index in the given {@link ExcerptContext}.
     *
     * @param index        the target index
     * @param knownIndex   the known starting index
     * @param ec           the excerpt context for reading
     * @param knownAddress the known address to start scanning from
     * @return the result of the scan
     */
    @Override
    public ScanResult linearScanTo(final long index, final long knownIndex, final ExcerptContext ec, final long knownAddress) {
        throwExceptionIfClosed();

        return indexing.linearScanTo(index, knownIndex, ec, knownAddress);
    }

    /**
     * Writes an end-of-file (EOF) marker in the given {@link Wire} and attempts to shrink the file.
     *
     * @param wire      the wire to write the EOF marker to
     * @param timeoutMS the timeout for writing the EOF marker
     * @return true if the EOF marker was written successfully, false otherwise
     */
    @Override
    public boolean writeEOF(@NotNull Wire wire, long timeoutMS) {
        throwExceptionIfClosed();

        String fileName = mappedFile.file().getAbsolutePath();

        // just in case we are about to release this
        if (wire.bytes().tryReserve(this)) {
            try {
                return writeEOFAndShrink(wire, timeoutMS);

            } finally {
                wire.bytes().release(this);
            }
        }

        // If unable to reserve bytes, create a new instance of MappedBytes and try again
        try (MappedBytes bytes = MappedBytes.mappedBytes(mappedFile.file(), mappedFile.chunkSize())) {
            Wire wire0 = WireType.valueOf(wire).apply(bytes);
            //! StoreAppenderTest#writeEofReplacementUsesStorePadding forces this replacement-Wire
            //! branch and requires it to inherit the store's physical padding mode. Exact-recovery
            //! preflight tests reject legacy targets earlier and do not execute this fallback.
            wire0.usePadding(dataVersion > 0);
            return writeEOFAndShrink(wire0, timeoutMS);

        } catch (Exception e) {
            Jvm.warn().on(getClass(), "unable to write the EOF file=" + fileName, e);
            return false;
        }
    }

    /**
     * Writes an end-of-file (EOF) marker to the wire and shrinks the file if necessary.
     *
     * @param wire      the wire to write the EOF marker to
     * @param timeoutMS the timeout for writing the EOF marker
     * @return true if the EOF marker was written successfully, false otherwise
     */
    boolean writeEOFAndShrink(@NotNull Wire wire, long timeoutMS) {
        boolean written = wire.writeEndOfWire(timeoutMS, TimeUnit.MILLISECONDS, writePosition());
        // Only a fresh EOF publication establishes this wire's exact final length.
        if (written && wire.bytes() instanceof MappedBytes)
            truncateIfEOF(wire, ((MappedBytes) wire.bytes()).mappedFile());
        return written;
    }

    // Best-effort cleanup must report even Errors without terminating the shared background releaser.
    @SuppressWarnings("java:S1181")
    static void truncateIfEOF(Wire wire, MappedFile file) {
        if (!Jvm.getBoolean(TRUNCATE_COMPLETED_ROLLS))
            return;
        final long end = wire.bytes().writePosition();
        // BinaryWire: END_OF_DATA then C3 'E' 'O' 'F', just written by this thread.
        // Use a plain long read: the marker need only be four-byte aligned.
        final long last = end < 8 ? 0 : wire.bytes().readLong(end - 8);
        if (end < 8 || last != 0x464f45c3c0000000L) {
            Jvm.debug().on(SingleChronicleQueueStore.class, "Not truncating without complete EOF: " + file.file()
                    + "; " + (end < 8 ? "fewer than 8 bytes (" + end + ")" : String.format("last8=0x%016x", last)));
            return;
        }
        if (OS.isWindows()) {
            Jvm.debug().on(SingleChronicleQueueStore.class, "Not truncating a live mapped file on Windows: " + file.file());
            return;
        }
        // Retain the EOF page and one read-ahead page, including a racing micro-touch.
        final long length = OS.pageAlign(end) + OS.pageSize();
        final ReferenceOwner owner = ReferenceOwner.temporary("EOF truncation");
        final Thread submitter = Thread.currentThread();
        final java.util.concurrent.atomic.AtomicBoolean submitting = new java.util.concurrent.atomic.AtomicBoolean(true);
        file.reserve(owner); // Keep the checked inode open; never reopen its pathname.
        try {
            BackgroundResourceReleaser.run(() -> {
                try {
                    // Core runs inline when full or stopped. Optional cleanup must not
                    // turn submission from an appender into synchronous filesystem work.
                    if (Thread.currentThread() == submitter && submitting.get()) {
                        Jvm.debug().on(SingleChronicleQueueStore.class, "Skipping EOF truncation: background releaser unavailable for " + file.file());
                        return;
                    }
                    FileChannel channel = file.raf().getChannel();
                    if (channel.size() > length)
                        channel.truncate(length);
                } catch (Throwable e) {
                    Jvm.warn().on(SingleChronicleQueueStore.class, "Unable to truncate " + file.file(), e);
                } finally {
                    file.release(owner);
                }
            });
        } finally {
            submitting.set(false);
        }
    }

    /**
     * Returns the data format version used by this store.
     *
     * @return the data format version
     */
    @Override
    public int dataVersion() {
        return dataVersion;
    }

    /**
     * Sets the cycle for this store.
     *
     * @param cycle the cycle to set
     * @return the updated {@link SingleChronicleQueueStore}
     */
    public SingleChronicleQueueStore cycle(int cycle) {
        throwExceptionIfClosedInSetter();

        this.cycle = cycle;
        return this;
    }

    /**
     * Returns the current cycle of the store.
     *
     * @return the current cycle
     */
    public int cycle() {
        return cycle;
    }

    /**
     * Returns the current file being used by this store.
     *
     * @return the file being used by this store
     */
    public File currentFile() {
        return mappedFile.file();
    }
}
