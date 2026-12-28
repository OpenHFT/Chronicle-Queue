/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.table;

import net.openhft.chronicle.bytes.MappedBytes;
import net.openhft.chronicle.bytes.MappedFile;
import net.openhft.chronicle.bytes.domestic.ReentrantFileLock;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.StackTrace;
import net.openhft.chronicle.core.annotation.UsedViaReflection;
import net.openhft.chronicle.core.io.AbstractCloseable;
import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.io.ClosedIllegalStateException;
import net.openhft.chronicle.core.io.IORuntimeException;
import net.openhft.chronicle.core.scoped.ScopedResource;
import net.openhft.chronicle.core.util.StringUtils;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.impl.TableStore;
import net.openhft.chronicle.queue.impl.single.MetaDataField;
import net.openhft.chronicle.wire.*;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.io.StreamCorruptedException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The {@code SingleTableStore} class is a concrete implementation of {@link TableStore}.
 * It provides functionality for managing metadata and working with mapped bytes in Chronicle Queue.
 * It handles both shared and exclusive file locks for thread-safety during operations.
 *
 * @param <T> Metadata type, which extends {@link Metadata}.
 */
public class SingleTableStore<T extends Metadata> extends AbstractCloseable implements TableStore<T> {
    public static final String SUFFIX = ".cq4t";
    private static final String SHARED_LOCK_TYPE = "shared";
    private static final String EXCLUSIVE_LOCK_TYPE = "exclusive";
    // Shared readers still use the reserved byte, which overlaps both legacy writers and the reentrant whole-file lock.
    private static final int EXCLUSIVE_LOCK_SIZE = 1;
    private static final long EXCLUSIVE_LOCK_START = Long.MAX_VALUE - EXCLUSIVE_LOCK_SIZE;

    private static final long timeoutMS = Jvm.getLong("chronicle.table.store.timeoutMS", 10_000L);
    private static final ConcurrentMap<String, RefCountedLock> PROCESS_FILE_LOCKS = new ConcurrentHashMap<>();
    static volatile Runnable afterUnlockBeforeCloseHook;
    @NotNull
    private final WireType wireType;
    @NotNull
    private final T metadata;
    @NotNull
    private final MappedBytes mappedBytes;
    @NotNull
    private final MappedFile mappedFile;
    @NotNull
    private final Wire mappedWire;

    /**
     * Constructor for creating a {@code SingleTableStore} via deserialization using {@link Demarshallable}.
     *
     * @param wire The {@link WireIn} instance used to read the serialized data.
     */
    @SuppressWarnings("unused")
    @UsedViaReflection
    private SingleTableStore(@NotNull final WireIn wire) {
        this.wireType = Objects.requireNonNull(wire.read(MetaDataField.wireType).object(WireType.class));
        this.mappedBytes = (MappedBytes) (wire.bytes());
        this.mappedFile = mappedBytes.mappedFile();

        wire.consumePadding();
        if (wire.bytes().readRemaining() > 0) {
            this.metadata = Objects.requireNonNull(wire.read(MetaDataField.metadata).typedMarshallable());
        } else {
            @SuppressWarnings("unchecked")
            T instance = (T) Metadata.NoMeta.INSTANCE;
            this.metadata = instance;
        }

        mappedWire = wireType.apply(mappedBytes);
        mappedWire.usePadding(true);

        singleThreadedCheckDisabled(true);
    }

    /**
     * Constructs a {@code SingleTableStore} with the provided wire type, mapped bytes, and metadata.
     *
     * @param wireType    The {@link WireType} being used.
     * @param mappedBytes The {@link MappedBytes} for the data store file.
     * @param metadata    The {@link Metadata} associated with this store.
     */
    SingleTableStore(@NotNull final WireType wireType,
                     @NotNull final MappedBytes mappedBytes,
                     @NotNull final T metadata) {
        this.wireType = wireType;
        this.metadata = metadata;
        this.mappedBytes = mappedBytes;
        this.mappedFile = mappedBytes.mappedFile();
        mappedWire = wireType.apply(mappedBytes);
        mappedWire.usePadding(true);

        singleThreadedCheckDisabled(true);
    }

    /**
     * Executes a code block with a shared lock on the specified file.
     *
     * @param file   The file to lock.
     * @param code   The function to execute with the locked file.
     * @param target A supplier providing the target object for the code block.
     * @param <T>    Type of the target object.
     * @param <R>    Return type of the function.
     * @return The result of the function applied to the target.
     */
    public static <T, R> R doWithSharedLock(@NotNull final File file,
                                            @NotNull final Function<T, ? extends R> code,
                                            @NotNull final Supplier<T> target) {
        return doWithLock(file, code, target, true);
    }

    /**
     * Executes a code block with an exclusive lock on the specified file.
     *
     * @param file   The file to lock.
     * @param code   The function to execute with the locked file.
     * @param target A supplier providing the target object for the code block.
     * @param <T>    Type of the target object.
     * @param <R>    Return type of the function.
     * @return The result of the function applied to the target.
     */
    public static <T, R> R doWithExclusiveLock(@NotNull final File file,
                                               @NotNull final Function<T, ? extends R> code,
                                               @NotNull final Supplier<T> target) {
        return doWithLock(file, code, target, false);
    }

    /**
     * Handles file locking and executes the provided code block.
     *
     * @param file    The file to lock.
     * @param code    The function to execute.
     * @param target  The target supplier.
     * @param shared  Whether to use a shared lock.
     * @param <T>     Type of the target object.
     * @param <R>     Return type of the function.
     * @return The result of the function applied to the target.
     */
    @SuppressWarnings("try") // Holding the acquired lock protects the callback until resource closure.
    private static <T, R> R doWithLock(@NotNull final File file,
                                       @NotNull final Function<T, ? extends R> code,
                                       @NotNull final Supplier<T> target,
                                       final boolean shared) {
        // Closing a second channel can release the process's original lock on Unix. Reuse the lock held
        // by this thread for both exclusive and nested shared calls.
        if (ReentrantFileLock.isHeldByCurrentThread(file))
            return code.apply(target.get());

        final String type = shared ? SHARED_LOCK_TYPE : EXCLUSIVE_LOCK_TYPE;
        final StandardOpenOption readOrWrite = shared ? StandardOpenOption.READ : StandardOpenOption.WRITE;

        // Retry only acquisition. Replaying a failing callback can repeat a committed update.
        final long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMS);
        final long startNanos = System.nanoTime();
        // Serialize threads within this JVM around opening and closing the FileChannel.
        // On Unix, closing any channel on a file drops all POSIX locks held by the process on that inode.
        final String key = canonicalLockKey(file);
        final RefCountedLock jvmLock = acquireProcessFileLock(key);
        boolean locked = false;
        try {
            if (jvmLock.lock.isHeldByCurrentThread()) {
                if (jvmLock.exclusiveLockActive)
                    return code.apply(target.get());
                if (jvmLock.sharedLockActive) {
                    if (shared)
                        return code.apply(target.get());
                    throw new IllegalStateException("Cannot upgrade shared lock to exclusive lock on file " + file);
                }
            }
            if (!tryAcquireJvmLock(jvmLock.lock, timeoutNanos))
                throw new IllegalStateException("Unable to claim exclusive " + type + " lock on file " + file);
            locked = true;
            try (FileChannel channel = FileChannel.open(file.toPath(), readOrWrite);
                 java.io.Closeable afterUnlock = SingleTableStore::runAfterUnlockBeforeCloseHook;
                 FileLock lock = awaitLock(channel, shared, file, startNanos, timeoutNanos)) {
                if (shared)
                    jvmLock.sharedLockActive = true;
                else
                    jvmLock.exclusiveLockActive = true;
                try {
                    return code.apply(target.get());
                } finally {
                    jvmLock.sharedLockActive = false;
                    jvmLock.exclusiveLockActive = false;
                }
            } catch (IOException e) {
                throw new IllegalStateException("Couldn't perform operation with " + type + " file lock", e);
            }
        } finally {
            try {
                if (locked)
                    jvmLock.lock.unlock();
            } finally {
                releaseProcessFileLock(key, jvmLock);
            }
        }
    }

    private static void runAfterUnlockBeforeCloseHook() {
        Runnable hook = afterUnlockBeforeCloseHook;
        if (hook != null)
            hook.run();
    }

    private static String canonicalLockKey(@NotNull final File file) {
        try {
            return file.getCanonicalPath();
        } catch (IOException e) {
            return file.getAbsolutePath();
        }
    }

    private static RefCountedLock acquireProcessFileLock(@NotNull final String key) {
        return PROCESS_FILE_LOCKS.compute(key, (k, existing) -> {
            RefCountedLock entry = existing != null ? existing : new RefCountedLock();
            entry.refs++;
            return entry;
        });
    }

    private static void releaseProcessFileLock(@NotNull final String key, @NotNull final RefCountedLock entry) {
        PROCESS_FILE_LOCKS.computeIfPresent(key, (k, current) -> {
            if (current != entry)
                return current;
            return --current.refs == 0 ? null : current;
        });
    }

    private static final class RefCountedLock {
        final ReentrantLock lock = new ReentrantLock();
        boolean sharedLockActive;
        boolean exclusiveLockActive;
        int refs;
    }

    private static boolean tryAcquireJvmLock(@NotNull final ReentrantLock jvmLock, final long timeoutNanos) {
        if (jvmLock.tryLock())
            return true;
        if (timeoutNanos <= 0L)
            return false;
        final long deadline = System.nanoTime() + timeoutNanos;
        boolean interrupted = false;
        try {
            for (; ; ) {
                final long remaining = deadline - System.nanoTime();
                if (remaining <= 0L)
                    return false;
                try {
                    if (jvmLock.tryLock(remaining, TimeUnit.NANOSECONDS))
                        return true;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted)
                Thread.currentThread().interrupt();
        }
    }

    private static FileLock awaitLock(FileChannel channel, boolean shared, File file,
                                      long startNanos, long timeoutNanos) {
        for (int count = 1; ; count++) {
            FileLock lock = tryLock(channel, shared, file, count, startNanos);
            if (lock != null)
                return lock;
            long remaining = timeoutNanos - (System.nanoTime() - startNanos);
            if (remaining <= 0)
                break;
            long delay = Math.min(250L, (long) count * count);
            Jvm.pause(Math.min(delay, TimeUnit.NANOSECONDS.toMillis(remaining)));
        }
        String type = shared ? SHARED_LOCK_TYPE : EXCLUSIVE_LOCK_TYPE;
        throw new IllegalStateException("Unable to claim exclusive " + type + " lock on file " + file);
    }

    private static FileLock tryLock(FileChannel channel, boolean shared, File file,
                                    int count, long startNanos) {
        try {
            // Share the reentrant lock used by metadata growth while still excluding independent queues.
            return shared
                    ? channel.tryLock(EXCLUSIVE_LOCK_START, EXCLUSIVE_LOCK_SIZE, true)
                    : ReentrantFileLock.tryLock(file, channel);
        } catch (IOException | OverlappingFileLockException unavailable) {
            if (count > 9 && Jvm.isDebugEnabled(SingleTableStore.class)) {
                final String type = shared ? SHARED_LOCK_TYPE : EXCLUSIVE_LOCK_TYPE;
                final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
                final String message = "Failed to acquire " + type + " lock on the table store file. Retrying, file="
                        + file.getAbsolutePath() + ", count=" + count + ", elapsed=" + elapsedMs + " ms";
                Jvm.debug().on(SingleTableStore.class, "", new StackTrace(message));
            }
            return null;
        }
    }

    @NotNull
    @Override
    public File file() {
        return mappedFile.file();
    }

    @Override
    public boolean readOnly() {
        return mappedBytes.isBackingFileReadOnly();
    }

    @Override
    public String dump(WireType wireType) {
        return dump(wireType, false);
    }

    /**
     * Dumps the contents of the {@code Wire} in either a verbose or abbreviated format.
     *
     * @param wireType The type of wire being dumped.
     * @param abbrev   Whether the output should be abbreviated.
     * @return A string representing the contents of the wire.
     */
    private String dump(@NotNull WireType wireType, final boolean abbrev) {

        final MappedBytes bytes = MappedBytes.mappedBytes(mappedFile);
        try {
            bytes.readLimit(bytes.realCapacity());
            Wire wire = wireType.apply(bytes);
            return Wires.fromSizePrefixedBlobs(wire, abbrev);
        } finally {
            bytes.releaseLast();
        }
    }

    @Override
    protected void performClose() {
        mappedBytes.close();
    }

    /**
     * @return creates a new instance of mapped bytes, because, for example the tailer and appender can be at different locations.
     */
    @NotNull
    @Override
    public MappedBytes bytes() {
        throwExceptionIfClosed();

        return MappedBytes.mappedBytes(mappedFile);
    }

    @NotNull
    @Override
    public String toString() {
        return getClass().getSimpleName() + "{" +
                "wireType=" + wireType +
                ", mappedFile=" + mappedFile +
                '}';
    }

    /**
     * Writes the table store data into the given {@link WireOut} for marshalling.
     *
     * @param wire The wire into which the table store data is written.
     */
    @Override
    public void writeMarshallable(@NotNull final WireOut wire) {

        wire.write(MetaDataField.wireType).object(wireType);

        if (metadata != Metadata.NoMeta.INSTANCE)
            wire.write(MetaDataField.metadata).typedMarshallable(this.metadata);

        // align to a word whether needed or not as a micro-optimisation.
        wire.writeAlignTo(Integer.BYTES, 0);
    }

    /**
     * Acquires a {@link LongValue} mapped to a specific key in the table store.
     * If the key does not exist, it will create a new entry with the specified default value.
     * A failed creation releases its provisional binding; the original publication failure is retained.
     *
     * @param key          The key for the value to acquire.
     * @param defaultValue The default value to use if the key doesn't exist.
     * @return The acquired {@link LongValue}.
     */
    @Override
    public synchronized LongValue acquireValueFor(CharSequence key, final long defaultValue) {
        return acquireOrGetValueFor(key, defaultValue, true);
    }

    @Override
    public synchronized LongValue getValueFor(CharSequence key) {
        return acquireOrGetValueFor(key, 0, false);
    }

    private LongValue acquireOrGetValueFor(CharSequence key, final long defaultValue, boolean createIfAbsent) {

        if (mappedBytes.isClosed())
            throw new ClosedIllegalStateException("Closed");

        mappedBytes.reserve(this);
        final long previousReadPosition = mappedBytes.readPosition();
        final long previousReadLimit = mappedBytes.readLimit();
        final long previousWritePosition = mappedBytes.writePosition();
        final long previousWriteLimit = mappedBytes.writeLimit();
        boolean restoreScanState = true;
        try {
            prepareForTableScan();
            while (mappedWire.readDataHeader()) {
                final int header = mappedBytes.readVolatileInt();
                if (Wires.isNotComplete(header))
                    break;
                final long readPosition = mappedBytes.readPosition();
                final int length = Wires.lengthOf(header);
                final ValueIn valueIn = readEventIfNameEquals(mappedWire, key);
                if (valueIn != null) {
                    return valueIn.int64ForBinding(null);
                }
                mappedBytes.readPosition(readPosition + length);
            }
            if (!createIfAbsent)
                return null;
            if (mappedBytes.isBackingFileReadOnly())
                throw new IllegalStateException("key " + key + " does not exist in readOnly TableStore and cannot be created");
            mappedBytes.writeLimit(mappedBytes.realCapacity());
            long start = mappedBytes.readPosition();
            mappedBytes.writePosition(start);
            // 256 bytes for the key and what precedes the value, as before, and the 8 bytes of the value: mapped
            // bytes now check that a write ends within the limit, where they checked only where it started.
            final long pos = mappedWire.enterHeader(256L + Long.BYTES);
            final LongValue longValue = wireType.newLongReference().get();
            boolean acquired = false;
            try {
                mappedWire.writeEventName(key).int64forBinding(defaultValue, longValue);
                mappedWire.writeAlignTo(Integer.BYTES, 0);
                mappedWire.updateHeader(pos, false, 0);
                long end = mappedBytes.writePosition();
                long chuckSize = mappedFile.chunkSize();
                long overlapSize = mappedFile.overlapSize();
                long endOfChunk = start == 0 ? 0 : Math.multiplyExact(((start - 1) / chuckSize) + 1, chuckSize);
                if (end - endOfChunk >= overlapSize)
                    throw new IllegalStateException("Misaligned write");
                // A successful creation retains the legacy write cursor; lookups are observational.
                restoreScanState = false;
                acquired = true;
                return longValue;
            } finally {
                // Publication can fail after the binding reserves mapped bytes. The caller never owns that value.
                // FailedMetadataPublicationTest covers checked failures, runtime failures and errors.
                if (!acquired)
                    Closeable.closeQuietly(longValue);
            }

        } catch (StreamCorruptedException | EOFException e) {
            throw new IORuntimeException("Unable to acquire table value in " + file()
                    + ", readPosition=" + mappedBytes.readPosition() + ", readLimit=" + mappedBytes.readLimit()
                    + ", writePosition=" + mappedBytes.writePosition() + ", writeLimit=" + mappedBytes.writeLimit(), e);

        } finally {
            try {
                if (restoreScanState)
                    restoreAfterTableScan(previousReadPosition, previousReadLimit,
                            previousWritePosition, previousWriteLimit);
            } finally {
                mappedBytes.release(this);
            }
        }
    }

    @Nullable
    private static ValueIn readEventIfNameEquals(WireIn wireIn, CharSequence expected) {
        try (ScopedResource<StringBuilder> stlSb = Wires.acquireStringBuilderScoped()) {
            StringBuilder sb = stlSb.get();
            final ValueIn valueIn = wireIn.readEventName(sb);
            if (StringUtils.equalsCaseIgnore(expected, sb)) {
                return valueIn;
            }
            return null;
        }
    }

    @Override
    public synchronized <T> void forEachKey(T accumulator, TableStoreIterator<T> tsIterator) {
        mappedBytes.reserve(this);
        final long previousReadPosition = mappedBytes.readPosition();
        final long previousReadLimit = mappedBytes.readLimit();
        final long previousWritePosition = mappedBytes.writePosition();
        final long previousWriteLimit = mappedBytes.writeLimit();
        try (ScopedResource<StringBuilder> stlSb = Wires.acquireStringBuilderScoped()) {
            StringBuilder sb = stlSb.get();
            prepareForTableScan();
            while (mappedWire.readDataHeader()) {
                final int header = mappedBytes.readVolatileInt();
                if (Wires.isNotComplete(header))
                    break;
                final long recordPosition = mappedBytes.readPosition();
                final int length = Wires.lengthOf(header);
                final ValueIn valueIn = mappedWire.readEventName(sb);
                tsIterator.accept(accumulator, sb, valueIn);
                mappedBytes.readPosition(recordPosition + length);
            }

        } catch (EOFException e) {
            throw new IORuntimeException(e);

        } finally {
            try {
                restoreAfterTableScan(previousReadPosition, previousReadLimit,
                        previousWritePosition, previousWriteLimit);
            } finally {
                mappedBytes.release(this);
            }
        }
    }

    @Override
    public <R> R doWithExclusiveLock(@NotNull final Function<TableStore<T>, ? extends R> code) {
        return doWithExclusiveLock(file(), code, () -> this);
    }

    @Override
    public T metadata() {
        return metadata;
    }

    private void prepareForTableScan() {
        mappedBytes.readPosition(0);
        final long scanLimit = mappedBytes.realCapacity();
        mappedBytes.writeLimit(mappedBytes.capacity());
        mappedBytes.readLimit(scanLimit);
    }

    private void restoreAfterTableScan(long readPosition, long readLimit,
                                       long writePosition, long writeLimit) {
        mappedBytes.readPosition(0);
        // Resetting an unchanged cursor at a mapping boundary can map/grow
        // the next chunk while our caller still holds the structural lock.
        if (mappedBytes.writePosition() != writePosition)
            mappedBytes.writePosition(writePosition);
        mappedBytes.writeLimit(writeLimit);
        mappedBytes.readLimit(readLimit);
        mappedBytes.readPosition(readPosition);
    }
}
