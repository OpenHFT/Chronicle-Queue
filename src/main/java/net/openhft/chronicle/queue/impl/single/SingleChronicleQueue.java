/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.*;
import net.openhft.chronicle.bytes.internal.HeapBytesStore;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.analytics.AnalyticsFacade;
import net.openhft.chronicle.core.annotation.PackageLocal;
import net.openhft.chronicle.core.announcer.Announcer;
import net.openhft.chronicle.core.io.AbstractCloseable;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.io.ClosedIllegalStateException;
import net.openhft.chronicle.core.io.IORuntimeException;
import net.openhft.chronicle.core.scoped.ScopedResource;
import net.openhft.chronicle.core.threads.CleaningThreadLocal;
import net.openhft.chronicle.core.threads.EventLoop;
import net.openhft.chronicle.core.threads.InterruptedRuntimeException;
import net.openhft.chronicle.core.threads.OnDemandEventLoop;
import net.openhft.chronicle.core.time.TimeProvider;
import net.openhft.chronicle.core.util.StringUtils;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.*;
import net.openhft.chronicle.queue.impl.*;
import net.openhft.chronicle.queue.impl.single.namedtailer.IndexUpdater;
import net.openhft.chronicle.queue.impl.single.namedtailer.IndexUpdaterFactory;
import net.openhft.chronicle.queue.impl.table.ReadonlyTableStore;
import net.openhft.chronicle.queue.impl.table.SingleTableStore;
import net.openhft.chronicle.queue.impl.table.ReadonlyTableStore;
import net.openhft.chronicle.queue.internal.AnalyticsHolder;
import net.openhft.chronicle.threads.DiskSpaceMonitor;
import net.openhft.chronicle.threads.TimingPauser;
import net.openhft.chronicle.wire.*;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.*;
import java.nio.file.Files;
import java.security.SecureRandom;
import java.text.ParseException;
import java.time.DateTimeException;
import java.time.format.DateTimeParseException;
import java.time.ZoneId;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.function.*;

import static java.util.Collections.emptyMap;
import static java.util.Collections.singletonMap;
import static net.openhft.chronicle.core.io.Closeable.closeQuietly;
import static net.openhft.chronicle.queue.TailerDirection.BACKWARD;
import static net.openhft.chronicle.queue.TailerDirection.NONE;
import static net.openhft.chronicle.queue.impl.single.DirectoryListing.UNSET_CYCLE;
import static net.openhft.chronicle.wire.Wires.SPB_HEADER_SIZE;
import static net.openhft.chronicle.wire.Wires.acquireBytesScoped;

/**
 * SingleChronicleQueue is an implementation of RollingChronicleQueue that supports appending
 * and reading of data from a file-based queue with roll cycles. This class is responsible
 * for managing the lifecycle, rolling logic, and the underlying storage.
 * <p>
 * It also supports various configurations such as event loop handling, wire types, buffer
 * management, and replication.
 */
@SuppressWarnings("this-escape")
public class SingleChronicleQueue extends AbstractCloseable implements RollingChronicleQueue {

    public static final String SUFFIX = ".cq4";
    public static final String DISCARD_FILE_SUFFIX = ".discard";
    public static final String QUEUE_METADATA_FILE = "metadata" + SingleTableStore.SUFFIX;
    public static final String DISK_SPACE_CHECKER_NAME = DiskSpaceMonitor.DISK_SPACE_CHECKER_NAME;
    public static final String REPLICATED_NAMED_TAILER_PREFIX = "replicated:";
    public static final String INDEX_LOCK_FORMAT = "index.%s.lock";
    public static final String INDEX_VERSION_FORMAT = "index.%s.version";

    private static final boolean SHOULD_CHECK_CYCLE = Jvm.getBoolean("chronicle.queue.checkrollcycle");
    static final int WARN_SLOW_APPENDER_MS = Jvm.getInteger("chronicle.queue.warnSlowAppenderMs", 100);
    private static final AtomicInteger ACTIVE_CALLBACK_DEPTH = new AtomicInteger();
    private static final ThreadLocal<Set<String>> ACTIVE_CONTEXT_LISTENER_CALLBACKS =
            new ThreadLocal<>();
    private final Object callbackCloseLock = new Object();
    private int activeInstanceCallbacks;
    private boolean closingAfterCallbacks;

    @NotNull
    protected final EventLoop eventLoop;
    @NotNull
    protected final TableStore<SCQMeta> metaStore;
    @NotNull
    protected final WireStorePool pool;
    protected final boolean doubleBuffer;
    final Supplier<TimingPauser> pauserSupplier;
    final long timeoutMS;
    @NotNull
    final File path;
    final String fileAbsolutePath;
    @Nullable
    private volatile String contextListenerCallbackKey;
    // Cache misses and close synchronize on the map; cache hits are lock-free.
    @SuppressWarnings("rawtypes")
    private final Map<BytesStore, LongValue> metaStoreMap = new ConcurrentHashMap<>();
    // Guarded by metaStoreMap. Set when performClose() closes the cache, not when close() starts,
    // so that a subclass can still write before it calls super.performClose().
    private boolean metaStoreMapClosed;
    private final StoreSupplier storeSupplier;
    private final long epoch;
    private final boolean isBuffered;
    private final boolean encodedOrEncrypted;
    @NotNull
    private final WireType wireType;
    private final long blockSize;
    private final long overlapSize;
    @NotNull
    private final Consumer<BytesRingBufferStats> onRingBufferStats;
    private final long bufferCapacity;
    private final int indexSpacing;
    private final int indexCount;
    @NotNull
    private final TimeProvider time;
    @NotNull
    private final BiFunction<RollingChronicleQueue, Wire, SingleChronicleQueueStore> storeFactory;
    private final Set<Closeable> closers = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Object closeDrainLock = new Object();
    private volatile boolean closeInitiated = false;
    private volatile Thread closeCallerThread;
    private volatile boolean queueTeardownDeferred = false;
    private volatile boolean queueTeardownCompleted = false;
    private final boolean readOnly;
    @NotNull
    private final CycleCalculator cycleCalculator;
    @Nullable
    private final LongValue lastAcknowledgedIndexReplicated;
    @Nullable
    private final LongValue lastIndexReplicated;
    private final LongValue lastIndexMSynced;
    @NotNull
    private final DirectoryListing directoryListing;
    private final Set<String> foreignFileNames = new HashSet<>();
    @NotNull
    private final WriteLock writeLock;
    private final boolean checkInterrupts;
    @NotNull
    private final RollingResourcesCache dateCache;
    private final WriteLock appendLock;
    @NotNull
    private final StoreFileListener storeFileListener;
    @NotNull
    private final RollCycle rollCycle;
    final AppenderListener appenderListener;
    @NotNull
    private final ContextListenerState contextListenerState;
    protected int sourceId;
    private int cycleFileRenamed = -1;
    @NotNull
    private Condition createAppenderCondition = NoOpCondition.INSTANCE;
    protected final ThreadLocal<ExcerptAppender> strongExcerptAppenderThreadLocal = CleaningThreadLocal.withCloseQuietly(this::createNewAppenderOnceConditionIsMet);
    private final long forceDirectoryListingRefreshIntervalMs;
    private final long[] chunkCount = {0};
    private final SyncMode syncMode;
    private final AtomicReference<SyncWatermark> requestedSyncWatermark = new AtomicReference<>(SyncWatermark.UNSET);
    private final AtomicReference<SyncWatermark> confirmedSyncWatermark = new AtomicReference<>(SyncWatermark.UNSET);
    private volatile SyncHandler syncHandler = DEFAULT_SYNC_HANDLER;
    private final long minFreeDiskSpaceBytes;
    @NotNull
    private final ToLongFunction<File> usableDiskSpaceProvider;

    static final SyncHandler DEFAULT_SYNC_HANDLER = (mbs, mappedFile, position, mode) -> {
        mbs.syncUpTo(position, mode);
        if (mode == SyncMode.SYNC && mappedFile != null && !mappedFile.readOnly()) {
            mappedFile.raf().getChannel().force(false);
        }
    };

    /**
     * Constructs a SingleChronicleQueue with the specified builder configuration.
     * This constructor sets up various configurations like rolling cycle, epoch,
     * buffering, path, wire type, and other queue-related settings based on the builder.
     *
     * @param builder the SingleChronicleQueueBuilder containing the configuration
     */
    protected SingleChronicleQueue(@NotNull final SingleChronicleQueueBuilder builder) {
        try {
            rollCycle = builder.rollCycle();
            cycleCalculator = cycleCalculator(builder.rollTimeZone());
            long epoch0 = builder.epoch();
            epoch = epoch0 == 0 ? rollCycle.defaultEpoch() : epoch0;
            dateCache = new RollingResourcesCache(rollCycle, epoch, textToFile(builder), fileToText());

            storeFileListener = builder.storeFileListener();
            storeSupplier = new StoreSupplier();
            pool = WireStorePool.withSupplier(storeSupplier, storeFileListener);
            isBuffered = builder.writeBufferMode().isAsynchronous();
            encodedOrEncrypted = builder.key() != null || builder.encodingSupplier() != null;
            path = builder.path();
            if (!builder.readOnly())
                //noinspection ResultOfMethodCallIgnored
                path.mkdirs();
            fileAbsolutePath = path.getAbsolutePath();
            wireType = builder.wireType();
            blockSize = builder.blockSize();
            // the maximum message size is 1L << 30 so greater overlapSize has no effect
            overlapSize = calcOverlapSize(blockSize);
            eventLoop = builder.eventLoop();
            bufferCapacity = builder.bufferCapacity();
            onRingBufferStats = builder.onRingBufferStats();
            indexCount = builder.indexCount();
            indexSpacing = builder.indexSpacing();
            time = builder.timeProvider();
            pauserSupplier = builder.pauserSupplier();
            // add a 20% random element to make it less likely threads will timeout at the same time.
            timeoutMS = (long) (builder.timeoutMS() * (1 + 0.2 * new SecureRandom().nextFloat())); // Not time critical
            storeFactory = builder.storeFactory();
            checkInterrupts = builder.checkInterrupts();
            metaStore = builder.metaStore();
            doubleBuffer = builder.doubleBuffer();
            syncMode = builder.syncMode();
            minFreeDiskSpaceBytes = builder.minFreeDiskSpaceBytes();
            usableDiskSpaceProvider = builder.usableDiskSpaceProvider();
            if (metaStore.readOnly() && !builder.readOnly()) {
                Jvm.warn().on(getClass(), "Forcing queue to be readOnly file=" + path);
                // need to set this on builder as it is used elsewhere
                builder.readOnly(metaStore.readOnly());
            }
            readOnly = builder.readOnly();
            RamBackedQueueWarning.warn(path.toPath(), blockSize, readOnly);
            appenderListener = builder.appenderListener();
            contextListenerState = builder.contextListenerState();

            if (metaStore instanceof ReadonlyTableStore) {
                this.directoryListing = new FileSystemDirectoryListing(path, fileNameToCycleFunction(), time, foreignFileNames);
            } else {
                this.directoryListing = readOnly
                        ? new TableDirectoryListingReadOnly(metaStore, time)
                        : new TableDirectoryListing(metaStore, path.toPath(), fileNameToCycleFunction(), time, foreignFileNames);
                directoryListing.init();
            }

            this.directoryListing.refresh(true);
            this.writeLock = builder.writeLock();

            // release the write lock if the process is dead
            if (writeLock instanceof TableStoreWriteLock) {
                writeLock.forceUnlockIfProcessIsDead();
            }

            this.appendLock = builder.appendLock();

            if (readOnly) {
                this.lastIndexReplicated = null;
                this.lastAcknowledgedIndexReplicated = null;
                this.lastIndexMSynced = null;
            } else {
                this.lastIndexReplicated = metaStore.doWithExclusiveLock(ts -> ts.acquireValueFor("chronicle.lastIndexReplicated", -1L));
                this.lastAcknowledgedIndexReplicated = metaStore.doWithExclusiveLock(ts -> ts.acquireValueFor("chronicle.lastAcknowledgedIndexReplicated", -1L));
                this.lastIndexMSynced = metaStore.doWithExclusiveLock(ts -> ts.acquireValueFor("chronicle.lastIndexMSynced", -1L));
            }

            this.forceDirectoryListingRefreshIntervalMs = builder.forceDirectoryListingRefreshIntervalMs();

            sourceId = builder.sourceId();

            DiskSpaceMonitor.INSTANCE.pollDiskSpace(path);

            Announcer.announce("net.openhft", "chronicle-queue",
                    AnalyticsFacade.isEnabled()
                            ? singletonMap("Analytics", "Chronicle Queue reports usage statistics. Learn more or turn off: https://github.com/OpenHFT/Chronicle-Queue/blob/ea/DISCLAIMER.adoc")
                            : emptyMap());

            final Map<String, String> additionalEventParameters = AnalyticsFacade.standardAdditionalProperties();
            additionalEventParameters.put("wire_type", wireType.toString());
            final String rollCycleName = rollCycle.toString();
            if (!rollCycleName.startsWith("TEST"))
                additionalEventParameters.put("roll_cycle", rollCycleName);

            AnalyticsHolder.instance().sendEvent("started", additionalEventParameters);

            singleThreadedCheckDisabled(true);
        } catch (Throwable t) {
            close();
            throw Jvm.rethrow(t);
        }
    }

    void validateContextListenerCompatibility() {
        validateContextListenerCompatibility(encodedOrEncrypted, isBuffered, doubleBuffer);
    }

    static void validateContextListenerCompatibility(boolean encodedOrEncrypted,
                                                     boolean asynchronous,
                                                     boolean doubleBuffered) {
        if (encodedOrEncrypted)
            throw new UnsupportedOperationException(
                    "contextListener is not supported on encoded or encrypted Enterprise queues");
        if (asynchronous)
            throw new UnsupportedOperationException(
                    "contextListener is not supported on asynchronous Enterprise write buffers");
        if (doubleBuffered)
            throw new UnsupportedOperationException(
                    "contextListener is not supported with double buffering");
    }

    /**
     * Calculates the overlap size based on the block size.
     * Ensures that the overlap size is capped at 1GB (1L << 30).
     *
     * @param blockSize the block size for the queue
     * @return the calculated overlap size
     */
    private static long calcOverlapSize(long blockSize) {
        final long overlapSize;
        if (blockSize < OS.SAFE_PAGE_SIZE)
            overlapSize = blockSize;
        else if (blockSize < OS.SAFE_PAGE_SIZE * 4)
            overlapSize = OS.SAFE_PAGE_SIZE;
        else if (blockSize < 4L << 30)
            overlapSize = blockSize / 4;
        else
            overlapSize = 1L << 30; // Maximum overlap size is 1GB
        return overlapSize;
    }

    /**
     * Sets a custom condition to be used for appender creation.
     *
     * @param createAppenderCondition the condition to be used for appender creation
     */
    protected void createAppenderCondition(@NotNull Condition createAppenderCondition) {
        this.createAppenderCondition = createAppenderCondition;
    }

    /**
     * Returns the default cycle calculator. The cycle calculator is responsible
     * for determining the rolling intervals and cycles based on the time zone.
     *
     * @param zoneId the ZoneId used for cycle calculation
     * @return the CycleCalculator instance
     */
    protected CycleCalculator cycleCalculator(ZoneId zoneId) {
        return DefaultCycleCalculator.INSTANCE;
    }

    /**
     * Converts a text string into a file using the queue's path and suffix.
     *
     * @param builder the SingleChronicleQueueBuilder containing the path configuration
     * @return a Function that converts text to a File
     */
    @NotNull
    private Function<String, File> textToFile(@NotNull SingleChronicleQueueBuilder builder) {
        return name -> new File(builder.path(), name + SUFFIX);
    }

    /**
     * Converts a File object into a text string, stripping the queue file suffix.
     *
     * @return a Function that converts a File to its name as a String
     */
    @NotNull
    private Function<File, String> fileToText() {
        return file -> {
            String name = file.getName();
            return name.substring(0, name.length() - SUFFIX.length());
        };
    }

    /**
     * Returns the source ID of this queue.
     *
     * @return the source ID as an integer
     */
    @Override
    public int sourceId() {
        return sourceId;
    }

    /**
     * Returns the highest index that at least one remote host has acknowledged. With more than
     * one remote host, other hosts can be behind this index. Returns -1 if no remote host has
     * acknowledged an index, or if replication is not enabled.
     *
     * @return the highest index that at least one remote host has acknowledged, or -1
     */
    @Override
    public long lastAcknowledgedIndexReplicated() {
        return lastAcknowledgedIndexReplicated == null ? -1 : lastAcknowledgedIndexReplicated.getVolatileValue(-1);
    }

    /**
     * Records an index that a remote host has acknowledged. The stored value only increases, so a
     * value lower than the current value is ignored.
     *
     * @param newValue an index that a remote host has acknowledged
     */
    @Override
    public void lastAcknowledgedIndexReplicated(long newValue) {
        if (lastAcknowledgedIndexReplicated != null)
            lastAcknowledgedIndexReplicated.setMaxValue(newValue);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void refreshDirectoryListing() {
        throwExceptionIfClosed();

        directoryListing.refresh(true);
    }

    /**
     * Returns the maximum last index that has been sent to any remote host during replication.
     * If replication is not enabled, returns -1.
     *
     * @return the last replicated index or -1 if not available
     */
    @Override
    public long lastIndexReplicated() {
        return lastIndexReplicated == null ? -1 : lastIndexReplicated.getVolatileValue(-1);
    }

    /**
     * Updates the last index that has been replicated to remote hosts.
     *
     * @param indexReplicated the new last replicated index value
     */
    @Override
    public void lastIndexReplicated(long indexReplicated) {
        if (lastIndexReplicated != null)
            lastIndexReplicated.setMaxValue(indexReplicated);
    }

    /**
     * Returns the last index that has been synchronized in milliseconds.
     * If synchronization is not enabled, returns -1.
     *
     * @return the last synchronized index in milliseconds, or -1 if not available
     */
    @Override
    public long lastIndexMSynced() {
        return lastIndexMSynced == null ? -1 : lastIndexMSynced.getVolatileValue(-1);
    }

    /**
     * Updates the last index that has been synchronized in milliseconds.
     *
     * @param lastIndexMSynced the new last synchronized index in milliseconds
     */
    @Override
    public void lastIndexMSynced(long lastIndexMSynced) {
        if (this.lastIndexMSynced != null)
            this.lastIndexMSynced.setMaxValue(lastIndexMSynced);
    }

    @Override
    public long lastRequestedSyncIndex() {
        return requestedSyncWatermark.get().index;
    }

    @Override
    public long lastRequestedSyncPosition() {
        return requestedSyncWatermark.get().position;
    }

    @Override
    public long lastConfirmedSyncIndex() {
        return confirmedSyncWatermark.get().index;
    }

    @Override
    public long lastConfirmedSyncPosition() {
        return confirmedSyncWatermark.get().position;
    }

    /**
     * Returns the configured {@link SyncMode} for mapped cycle files.
     *
     * @return the queue sync mode
     */
    @NotNull
    public SyncMode syncMode() {
        return syncMode;
    }

    // visible for testing
    void syncHandler(@NotNull SyncHandler syncHandler) {
        this.syncHandler = Objects.requireNonNull(syncHandler, "syncHandler");
    }

    void syncMappedBytesStore(@NotNull MappedBytesStore mbs, @Nullable MappedFile mappedFile,
                              long position, long index) {
        final SyncMode mode = this.syncMode;
        if (mode == SyncMode.NONE)
            return;

        final long normalizedIndex = index >= 0L ? index : -1L;
        final long normalizedPosition = Math.max(position, -1L);
        advanceSyncWatermark(requestedSyncWatermark, normalizedIndex, normalizedPosition);

        try {
            syncHandler.sync(mbs, mappedFile, position, mode);
        } catch (IOException e) {
            throw new IORuntimeException("Failed to sync mapped store up to position " + position, e);
        }

        if (mode == SyncMode.SYNC) {
            advanceSyncWatermark(confirmedSyncWatermark, normalizedIndex, normalizedPosition);
            if (normalizedIndex >= 0L)
                lastIndexMSynced(normalizedIndex);
        }
    }

    private static void advanceSyncWatermark(@NotNull AtomicReference<SyncWatermark> ref, long index, long position) {
        while (true) {
            final SyncWatermark current = ref.get();
            if (index > current.index || (index == current.index && position > current.position)) {
                if (ref.compareAndSet(current, new SyncWatermark(index, position)))
                    return;
            } else {
                return;
            }
        }
    }

    @FunctionalInterface
    interface SyncHandler {
        void sync(@NotNull MappedBytesStore mbs, @Nullable MappedFile mappedFile,
                  long position, @NotNull SyncMode mode) throws IOException;
    }

    private static final class SyncWatermark {
        static final SyncWatermark UNSET = new SyncWatermark(-1L, -1L);
        final long index;
        final long position;

        SyncWatermark(long index, long position) {
            this.index = index;
            this.position = position;
        }
    }

    /**
     * Unsupported operation. Currently, clear is not implemented.
     */
    @Override
    public void clear() {
        throw new UnsupportedOperationException("Not yet implemented");
    }

    /**
     * Returns the file representing the queue's directory path.
     *
     * @return the File object for the queue's directory
     */
    @Override
    @NotNull
    public File file() {
        return path;
    }

    /**
     * Returns the absolute path of the queue's directory as a string.
     *
     * @return the absolute path of the queue directory
     */
    @NotNull
    @Override
    public String fileAbsolutePath() {
        return fileAbsolutePath;
    }

    /**
     * Dumps the last header of the last cycle of the queue. This provides debugging
     * information about the state of the last cycle's header.
     *
     * @return a string representation of the last cycle's header
     */
    @Override
    public @NotNull String dumpLastHeader() {
        StringBuilder sb = new StringBuilder(256);
        try (SingleChronicleQueueStore wireStore = storeForCycle(lastCycle(), epoch, false, null)) {
            sb.append(wireStore.dumpHeader());
        }
        return sb.toString();
    }

    /**
     * Dumps the contents of the entire queue, including metadata and each cycle.
     * This provides a full debugging view of the queue's state.
     *
     * @return a string representation of the queue's metadata and cycles
     */
    @NotNull
    @Override
    public String dump() {
        StringBuilder sb = new StringBuilder(1024);
        sb.append(metaStore.dump(wireType));
        for (int i = firstCycle(), max = lastCycle(); i <= max; i++) {
            try (SingleChronicleQueueStore commonStore = storeForCycle(i, epoch, false, null)) {
                if (commonStore != null)
                    sb.append(commonStore.dump(wireType));
            }
            // Incrementing past Integer.MAX_VALUE would wrap back to Integer.MIN_VALUE.
            if (i == max)
                break;
        }
        return sb.toString();
    }

    /**
     * Dumps the contents of the queue from a given index range into a Writer.
     * If there are no more messages in the queue or the target index is beyond the range, it terminates the dump.
     *
     * @param writer    the Writer to output the queue contents to
     * @param fromIndex the starting index from where to dump
     * @param toIndex   the ending index where the dump should stop
     */
    @Override
    public void dump(@NotNull Writer writer, long fromIndex, long toIndex) {
        try {
            long firstIndex = firstIndex();
            writer.append("# firstIndex: ").append(Long.toHexString(firstIndex)).append("\n");
            try (ExcerptTailer tailer = createTailer()) {
                if (!tailer.moveToIndex(fromIndex)) {
                    if (firstIndex > fromIndex) {
                        tailer.toStart();
                    } else {
                        return;
                    }
                }
                try (ScopedResource<Bytes<Void>> stlBytes = acquireBytesScoped()) {
                    Bytes<?> bytes = stlBytes.get();
                    TextWire text = new TextWire(bytes);

                    // Iterate through documents and dump their contents
                    while (true) {
                        try (DocumentContext dc = tailer.readingDocument()) {
                            if (!dc.isPresent()) {
                                writer.append("# no more messages at ").append(Long.toHexString(dc.index())).append("\n");
                                return;
                            }
                            if (dc.index() > toIndex)
                                return;
                            writer.append("# index: ").append(Long.toHexString(dc.index())).append("\n");
                            Wire wire = dc.wire();
                            long start = wire.bytes().readPosition();
                            try {
                                text.clear();
                                wire.copyTo(text);
                                writer.append(bytes.toString());

                            } catch (Exception e) {
                                wire.bytes().readPosition(start);
                                writer.append(wire.bytes()).append("\n");
                            }
                        }
                    }
                }
            }
        } catch (Exception e) {
            e.printStackTrace(new PrintWriter(writer));

        } finally {
            try {
                writer.flush();
            } catch (IOException e) {
                Jvm.debug().on(SingleChronicleQueue.class, e);
            }
        }
    }

    /**
     * Returns the chunk count. Used in testing.
     *
     * @return the chunk count
     */
    public long chunkCount() {
        return chunkCount[0];
    }

    /**
     * Returns the number of index entries.
     *
     * @return the index count
     */
    @Override
    public int indexCount() {
        return indexCount;
    }

    /**
     * Returns the spacing between index entries.
     *
     * @return the index spacing
     */
    @Override
    public int indexSpacing() {
        return indexSpacing;
    }

    /**
     * Returns the epoch time used for roll cycles.
     *
     * @return the epoch time
     */
    @Override
    public long epoch() {
        return epoch;
    }

    /**
     * Returns the roll cycle used by the queue.
     *
     * @return the roll cycle
     */
    @Override
    @NotNull
    public RollCycle rollCycle() {
        return this.rollCycle;
    }

    /**
     * Indicates whether the queue uses asynchronous buffering for appending.
     * In asynchronous mode, appends are handled by a background thread.
     *
     * @return true if the queue uses asynchronous buffering, false otherwise
     */
    public boolean buffered() {
        return this.isBuffered;
    }

    /**
     * Returns the event loop used by the queue.
     *
     * @return the event loop
     */
    @NotNull
    public EventLoop eventLoop() {
        return this.eventLoop;
    }

    /**
     * Constructs a new {@link ExcerptAppender} once the {@link #createAppenderCondition} is met.
     *
     * @return the new ExcerptAppender
     * @throws InterruptedRuntimeException if the thread is interrupted while waiting for the condition
     */
    @NotNull
    protected ExcerptAppender createNewAppenderOnceConditionIsMet() {
        try {
            createAppenderCondition.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedRuntimeException("Interrupted waiting for condition to create appender", e);
        }
        return constructAppender();
    }

    /**
     * Construct a new {@link ExcerptAppender}.
     * <p>
     * This is protected so sub-classes can override the creation of an appender,
     * to create a new appender, sub-classes should call {@link #createNewAppenderOnceConditionIsMet()}
     *
     * @return the new ExcerptAppender
     */
    @NotNull
    protected ExcerptAppender constructAppender() {
        final WireStorePool newPool = WireStorePool.withSupplier(storeSupplier, storeFileListener);
        return new StoreAppender(this, newPool, checkInterrupts);
    }

    /**
     * Returns the StoreFileListener used by the queue.
     *
     * @return the StoreFileListener
     */
    protected StoreFileListener storeFileListener() {
        return storeFileListener;
    }

    @NotNull
    ContextListenerState newContextListenerState(
            StoreAppender appender, StoreAppender.StoreAppenderContext context) {
        return contextListenerState.forAppender(appender, context);
    }

    void enterContextListenerCallback() {
        final String callbackKey = contextListenerCallbackKey();
        Set<String> active = ACTIVE_CONTEXT_LISTENER_CALLBACKS.get();
        if (active == null) {
            active = new HashSet<>();
            ACTIVE_CONTEXT_LISTENER_CALLBACKS.set(active);
        }
        if (!active.add(callbackKey)) {
            if (active.isEmpty())
                ACTIVE_CONTEXT_LISTENER_CALLBACKS.remove();
            throw new IllegalStateException("A Queue context listener callback is already active for " +
                    callbackKey + " on thread " + Thread.currentThread().getName());
        }
        boolean entered = false;
        try {
            synchronized (callbackCloseLock) {
                if (closingAfterCallbacks || isClosing())
                    throw new ClosedIllegalStateException(getClass().getName() + " closed for "
                            + Thread.currentThread().getName());
                activeInstanceCallbacks++;
            }
            ACTIVE_CALLBACK_DEPTH.incrementAndGet();
            entered = true;
        } finally {
            if (!entered) {
                active.remove(callbackKey);
                if (active.isEmpty())
                    ACTIVE_CONTEXT_LISTENER_CALLBACKS.remove();
            }
        }
    }

    void exitContextListenerCallback() {
        final Set<String> active = ACTIVE_CONTEXT_LISTENER_CALLBACKS.get();
        if (active != null && active.remove(contextListenerCallbackKey())) {
            ACTIVE_CALLBACK_DEPTH.decrementAndGet();
            if (active.isEmpty())
                ACTIVE_CONTEXT_LISTENER_CALLBACKS.remove();
            synchronized (callbackCloseLock) {
                if (--activeInstanceCallbacks <= 0) {
                    activeInstanceCallbacks = 0;
                    callbackCloseLock.notifyAll();
                }
            }
        }
    }

    void throwIfContextListenerCallbackActive() {
        if (ACTIVE_CALLBACK_DEPTH.get() == 0)
            return;
        final Set<String> active = ACTIVE_CONTEXT_LISTENER_CALLBACKS.get();
        if (active != null && active.contains(contextListenerCallbackKey()))
            throw new IllegalStateException("Cannot enter a Queue appender from a context listener callback; " +
                    "write through the supplied method writer instead");
    }

    private String contextListenerCallbackKey() {
        String callbackKey = contextListenerCallbackKey;
        if (callbackKey != null)
            return callbackKey;
        synchronized (this) {
            callbackKey = contextListenerCallbackKey;
            if (callbackKey == null) {
                try {
                    contextListenerCallbackKey = callbackKey = path.toPath().toRealPath().toString();
                } catch (IOException e) {
                    throw new UncheckedIOException("Unable to resolve Queue callback path " + path, e);
                }
            }
        }
        return callbackKey;
    }

    // used by enterprise CQ
    WireStoreSupplier storeSupplier() {
        return storeSupplier;
    }

    /**
     * Acquires an {@link ExcerptAppender} from a thread-local pool of appenders.
     * If the queue is in read-only mode, an IllegalStateException is thrown.
     *
     * @return the ExcerptAppender
     */
    @SuppressWarnings("deprecation")
    @NotNull
    public ExcerptAppender acquireAppender() {
        return ThreadLocalAppender.acquireThreadLocalAppender(this);
    }

    /**
     * Acquires a thread-local ExcerptAppender for the given queue.
     * If the queue is in read-only mode, an IllegalStateException is thrown.
     *
     * @param queue the SingleChronicleQueue for which the appender is acquired
     * @return the ExcerptAppender
     * @throws IllegalStateException if the queue is in read-only mode
     */
    @NotNull
    ExcerptAppender acquireThreadLocalAppender(@NotNull SingleChronicleQueue queue) {
        queue.throwExceptionIfClosed();
        queue.throwIfContextListenerCallbackActive();
        if (queue.readOnly)
            throw new IllegalStateException("Can't append to a read-only chronicle");

        ExcerptAppender res = strongExcerptAppenderThreadLocal.get();

        if (res.isClosing())
            strongExcerptAppenderThreadLocal.set(res = createNewAppenderOnceConditionIsMet());

        return res;
    }

    /**
     * Creates a new {@link ExcerptAppender}. If the queue is in read-only mode,
     * an {@link IllegalStateException} is thrown.
     *
     * @return a new ExcerptAppender
     * @throws IllegalStateException if the queue is read-only
     */
    @NotNull
    @Override
    public ExcerptAppender createAppender() {
        throwExceptionIfClosed();
        throwIfContextListenerCallbackActive();

        if (readOnly)
            throw new IllegalStateException("Can't append to a read-only chronicle");

        return createNewAppenderOnceConditionIsMet();
    }

    /**
     * @return the {@link WriteLock} that is used to lock writes to the queue. This is the mechanism used to
     * coordinate writes from multiple threads and processes.
     * <p>This lock should only be held for a short time, as it will block progress of any writers to
     * this queue. The default behaviour of {@link TableStoreWriteLock} is to override the lock after a timeout.
     *
     * <p>This is also used to protect rolling to the next cycle
     */
    @NotNull
    WriteLock writeLock() {
        return writeLock;
    }

    /**
     * @return the {@link WriteLock} that is used to lock appends. This is only used by Queue Enterprise
     * sink replication handlers. See Queue Enterprise docs for more details.
     */
    public WriteLock appendLock() {
        return appendLock;
    }

    /**
     * Creates an {@link ExcerptTailer} with a specific ID. The tailer will use the
     * provided ID to track its position, and the preconditions for creating a tailer
     * are verified before initialization.
     *
     * @param id the identifier for the tailer
     * @return a new ExcerptTailer
     * @throws NamedTailerNotAvailableException if the tailer is not available due to replication locks
     */
    @NotNull
    @Override
    public ExcerptTailer createTailer(String id) {
        verifyTailerPreconditions(id);
        IndexUpdater indexUpdater = IndexUpdaterFactory.createIndexUpdater(id, this); // NOSONAR

        // refresh the listing before creating the tailer
        directoryListing.refresh(true);

        // create the tailer based on up-to-date information.
        final StoreTailer storeTailer = new StoreTailer(this, pool, indexUpdater);
        storeTailer.singleThreadedCheckReset();
        return storeTailer;
    }

    /**
     * Verifies the preconditions before creating a tailer. Ensures the queue is not
     * closed and handles specific cases for replicated named tailers.
     *
     * @param id the identifier for the tailer, may be null for non-named tailers
     * @throws NamedTailerNotAvailableException if a named tailer is not available
     */
    private void verifyTailerPreconditions(String id) {
        // Preconditions for all tailer types
        throwExceptionIfClosed();

        // Named tailer preconditions
        if (id == null) return;
        if (appendLock.locked() && id.startsWith(REPLICATED_NAMED_TAILER_PREFIX)) {
            throw new NamedTailerNotAvailableException(id, NamedTailerNotAvailableException.Reason.NOT_AVAILABLE_ON_SINK);
        }
    }

    /**
     * Acquires a LongValue object for a given ID from the metadata store.
     * This is typically used to track indexes for specific IDs.
     *
     * @param id the identifier for which to acquire the index
     * @return a LongValue representing the index for the given ID
     */
    @Override
    @NotNull
    public LongValue indexForId(@NotNull String id) {
        return this.metaStore.doWithExclusiveLock(ts -> ts.acquireValueFor(NamedTailerMetadata.INDEX_PREFIX + id, 0L));
    }

    /**
     * Returns detached committed named-tailer positions in raw name order without creating keys.
     * Structural registration is locked during the scan; independently updated index values are
     * not an atomic multi-tailer snapshot. Zero denotes a never-read or parked tailer.
     * Replicated lock/version bookkeeping is excluded; distinguishable legacy ids are retained.
     *
     * @return a detached name-to-index map, empty when there is no metadata table
     */
    public NavigableMap<String, Long> namedTailerIndexes() {
        throwExceptionIfClosed();
        if (!metaStore.readOnly())
            return metaStore.doWithExclusiveLock(SingleChronicleQueue::scanNamedTailerIndexes);
        if (!(metaStore instanceof SingleTableStore))
            return new TreeMap<>();
        File metadataFile = new File(path, QUEUE_METADATA_FILE);
        return SingleTableStore.doWithSharedLock(metadataFile,
                SingleChronicleQueue::scanNamedTailerIndexes, () -> metaStore);
    }

    /**
     * Reads detached named-tailer positions from an already opened metadata table, without opening roll files.
     * The caller must hold the table's structural lock or exclusively own a stable copy. The scan does not
     * create keys, change the table's cursor state or close the caller-owned table.
     *
     * @param tableStore the metadata table to inspect
     * @return committed positions with replication bookkeeping excluded
     */
    public static NavigableMap<String, Long> scanNamedTailerIndexes(TableStore<?> tableStore) {
        final NavigableMap<String, Long> metadataIndexes = new TreeMap<>();
        tableStore.forEachKey(metadataIndexes, (acc, key, value) -> {
            final String k = key.toString();
            if (k.startsWith(NamedTailerMetadata.INDEX_PREFIX))
                acc.put(k.substring(NamedTailerMetadata.INDEX_PREFIX.length()), value.int64());
        });

        return NamedTailerMetadata.selectNamedTailerIndexes(metadataIndexes);
    }

    /**
     * Acquires the version index for a given ID from the metadata store.
     *
     * @param id the identifier for which to acquire the version index
     * @return a LongValue representing the version index for the given ID
     */
    @NotNull
    public LongValue indexVersionForId(@NotNull String id) {
        return this.metaStore.doWithExclusiveLock((ts) -> ts.acquireValueFor(String.format(INDEX_VERSION_FORMAT, id), -1L));
    }

    /**
     * Creates a write lock specifically for versioned indexes identified by the given ID.
     *
     * @param id the identifier for which to create the write lock
     * @return a new TableStoreWriteLock for the version index
     */
    @NotNull
    public TableStoreWriteLock versionIndexLockForId(@NotNull String id) {
        return new TableStoreWriteLock(
                metaStore,
                pauserSupplier,
                timeoutMS * 3 / 2,
                String.format(SingleChronicleQueue.INDEX_LOCK_FORMAT, id)
        );
    }

    /**
     * Creates a default {@link ExcerptTailer} for the queue. If the queue is closed,
     * an exception is thrown.
     *
     * @return a new ExcerptTailer
     */
    @NotNull
    @Override
    public ExcerptTailer createTailer() {
        throwExceptionIfClosed();

        return createTailer(null);
    }

    /**
     * Retrieves or creates a {@link SingleChronicleQueueStore} for a specific cycle.
     * The store is acquired from the pool, and if createIfAbsent is true, a new store
     * is created if it doesn't already exist.
     *
     * @param cycle          the cycle for which to acquire the store
     * @param epoch          the epoch time
     * @param createIfAbsent whether to create a store if it doesn't exist
     * @param oldStore       the previous store, if available
     * @return the acquired or created SingleChronicleQueueStore, or null if unavailable
     */
    @Nullable
    @Override
    public final SingleChronicleQueueStore storeForCycle(int cycle, final long epoch, boolean createIfAbsent, SingleChronicleQueueStore oldStore) {
        return this.pool.acquire(cycle,
                createIfAbsent ? WireStoreSupplier.CreateStrategy.CREATE : WireStoreSupplier.CreateStrategy.READ_ONLY,
                oldStore);
    }

    // Only skip a confirmed deletion. Access failures and pending writes must preserve the checkpoint.
    int successorOfDeletedCycle(final int cycle) {
        final File file = dateCache.resourceFor(cycle).path;
        if (!Files.notExists(file.toPath()))
            return -1;
        final int successor = storeSupplier.toCycle(storeSupplier.cycleTree(true).higherEntry(dateCache.toLong(file)));
        return Files.notExists(file.toPath()) ? successor : -1;
    }

    /**
     * Returns the next cycle in the specified direction.
     *
     * @param cycle     the current cycle
     * @param direction the direction (forward or backward) in which to find the next cycle
     * @return the next cycle
     * @throws ParseException if there is an error parsing cycle data
     */
    @Override
    public int nextCycle(int cycle, @NotNull TailerDirection direction) throws ParseException {
        throwExceptionIfClosed();

        return pool.nextCycle(cycle, direction);
    }

    /**
     * Will give you the number of excerpts between 2 index?s ( as exists on the current file system ). If intermediate chronicle files are removed
     * this will effect the result.
     *
     * @param fromIndex the lower index
     * @param toIndex   the higher index
     * @return will give you the number of excerpts between 2 index?s. It?s not as simple as just subtracting one number from the other.
     * @throws IllegalStateException if we are not able to read the chronicle files
     */
    @Override
    public long countExcerpts(long fromIndex, long toIndex) {
        throwExceptionIfClosed();

        try (ExcerptTailer tailer = createTailer()) {
            if (fromIndex > toIndex) {
                long temp = fromIndex;
                fromIndex = toIndex;
                toIndex = temp;
            }

            // if the are the same
            if (fromIndex == toIndex)
                return 0;

            long result = 0;

            // some of the sequences maybe at -1 so we will add 1 to the cycle and update the result
            // accordingly
            RollCycle rollCycle = rollCycle();
            long sequenceNotSet = rollCycle.toSequenceNumber(-1);

            if (rollCycle.toSequenceNumber(fromIndex) == sequenceNotSet) {
                result++;
                fromIndex++;
            }

            if (rollCycle.toSequenceNumber(toIndex) == sequenceNotSet) {
                result--;
                toIndex++;
            }

            int lowerCycle = rollCycle.toCycle(fromIndex);
            int upperCycle = rollCycle.toCycle(toIndex);

            if (lowerCycle == upperCycle)
                return toIndex - fromIndex;

            long upperSeqNum = rollCycle.toSequenceNumber(toIndex);
            long lowerSeqNum = rollCycle.toSequenceNumber(fromIndex);

            if (lowerCycle + 1 == upperCycle) {
                long l = countWithOwnedTailer(tailer, lowerCycle);
                result += (l - lowerSeqNum) + upperSeqNum;
                return result;
            }

            NavigableSet<Long> cycles;
            try {
                cycles = listCyclesBetween(lowerCycle, upperCycle);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }

            if (cycles.first() == lowerCycle) {
                // because we are inclusive, for example  if we were at the end, then this
                // is 1 except rather than zero
                long l = countWithOwnedTailer(tailer, lowerCycle);
                result += (l - lowerSeqNum);
            } else {
                throw new IllegalStateException("Cycle not found, lower-cycle=" + Long.toHexString(lowerCycle));
            }

            if (cycles.last() == upperCycle) {
                result += upperSeqNum;
            } else {
                throw new IllegalStateException("Cycle not found,  upper-cycle=" + Long.toHexString(upperCycle));
            }

            if (cycles.size() == 2)
                return result;

            final long[] array = cycles.stream().mapToLong(i -> i).toArray();
            for (int i = 1; i < array.length - 1; i++) {
                long x = countWithOwnedTailer(tailer, Math.toIntExact(array[i]));
                result += x;
            }

            return result;
        }
    }

    private static long countWithOwnedTailer(ExcerptTailer tailer, int cycle) {
        // countExcerpts owns this cursor. Custom tailers keep their counting semantics.
        if (tailer.getClass() == StoreTailer.class)
            return ((StoreTailer) tailer).countExcerptsAndRelease(cycle);
        return tailer.excerptsInCycle(cycle);
    }

    /**
     * Lists the cycles between the specified lower and upper cycle values.
     *
     * @param lowerCycle the starting cycle
     * @param upperCycle the ending cycle
     * @return a NavigableSet of Long values representing the cycles between the lower and upper cycle
     */
    public NavigableSet<Long> listCyclesBetween(int lowerCycle, int upperCycle) {
        throwExceptionIfClosed();

        return pool.listCyclesBetween(lowerCycle, upperCycle);
    }

    NavigableSet<Long> listFreshPhysicalCycles() {
        return listFreshPhysicalCycles(false);
    }

    NavigableSet<Long> listFreshPhysicalCycles(boolean failOnForeignFile) {
        return storeSupplier.freshPhysicalCycles(failOnForeignFile);
    }

    void evictCachedCycleMapping(int cycle) {
        storeSupplier.evictCycleMapping(cycle);
    }

    /**
     * Adds a {@link Closeable} listener that will be closed when this queue is closed.
     *
     * @param key the Closeable to add to the close listeners
     */
    public <T> void addCloseListener(Closeable key) {
        boolean closeImmediately = false;
        synchronized (closers) {
            if (queueTeardownCompleted) {
                closeImmediately = true;
            } else {
                if (!closers.isEmpty())
                    closers.removeIf(SingleChronicleQueue::canPruneCloser);
                closers.add(key);
            }
        }
        if (closeImmediately)
            closeQuietly(key);
    }

    private static boolean canPruneCloser(final Closeable c) {
        if (!c.isClosed())
            return false;
        if (c instanceof StoreAppender)
            return !((StoreAppender) c).isActiveForQueueClose(null);
        if (c instanceof StoreTailer)
            return !((StoreTailer) c).isActiveForQueueClose(null);
        return true;
    }

    boolean isCloseInitiated() {
        return closeInitiated
                || (getClass() == SingleChronicleQueue.class && isClosing());
    }

    void onHandleOperationEnded() {
        if (!isCloseInitiated())
            return;
        boolean finishNow = false;
        synchronized (closeDrainLock) {
            closeDrainLock.notifyAll();
            if (queueTeardownDeferred && !queueTeardownCompleted
                    && !hasOtherThreadActiveOperation(closeCallerThread)) {
                queueTeardownCompleted = true;
                finishNow = true;
            }
        }
        if (finishNow) {
            finishQueueClose();
        }
    }

    private boolean hasOtherThreadActiveOperation(@Nullable final Thread excludeThread) {
        synchronized (closers) {
            for (Closeable c : closers) {
                if (c instanceof StoreAppender) {
                    if (((StoreAppender) c).isActiveForQueueClose(excludeThread))
                        return true;
                } else if (c instanceof StoreTailer) {
                    if (((StoreTailer) c).isActiveForQueueClose(excludeThread))
                        return true;
                }
            }
        }
        return false;
    }

    private int countOtherThreadActiveOperations(@Nullable final Thread excludeThread) {
        int count = 0;
        synchronized (closers) {
            for (Closeable c : closers) {
                if (c instanceof StoreAppender) {
                    if (((StoreAppender) c).isActiveForQueueClose(excludeThread))
                        count++;
                } else if (c instanceof StoreTailer) {
                    if (((StoreTailer) c).isActiveForQueueClose(excludeThread))
                        count++;
                }
            }
        }
        return count;
    }

    /**
     * Performs the closing operations for this queue. All resources are closed in a synchronized
     * block, and special care is taken to close the event loop and other important components.
     */
    @Override
    protected void assertCloseable() {
        final Set<String> activeOnCurrentThread = ACTIVE_CALLBACK_DEPTH.get() != 0
                ? ACTIVE_CONTEXT_LISTENER_CALLBACKS.get()
                : null;
        final boolean callerInCallback = activeOnCurrentThread != null && !activeOnCurrentThread.isEmpty();
        final String callbackKey = contextListenerCallbackKey;
        if (callerInCallback && callbackKey != null && activeOnCurrentThread.contains(callbackKey))
            throw new IllegalStateException(
                    "Cannot close a Queue from a context listener callback; return from the callback first");
        boolean interrupted = false;
        synchronized (callbackCloseLock) {
            try {
                if (activeInstanceCallbacks > 0 && callerInCallback)
                    throw new IllegalStateException(
                            "Cannot close a Queue with active context listener callbacks from a context listener callback; " +
                                    "return from the callback first");
                while (activeInstanceCallbacks > 0) {
                    try {
                        callbackCloseLock.wait();
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                super.assertCloseable();
                closingAfterCallbacks = true;
            } finally {
                if (interrupted)
                    Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    protected void performClose() {
        final Thread caller = Thread.currentThread();
        closeCallerThread = caller;
        closeInitiated = true;

        boolean finishNow = false;
        if (!hasOtherThreadActiveOperation(caller)) {
            synchronized (closeDrainLock) {
                if (!queueTeardownCompleted) {
                    queueTeardownCompleted = true;
                    finishNow = true;
                }
            }
        } else {
            final long waitTimeoutMs = Math.max(100L, timeoutMS);
            final long deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitTimeoutMs);
            synchronized (closeDrainLock) {
                while (hasOtherThreadActiveOperation(caller)) {
                    final long remainingNs = deadlineNs - System.nanoTime();
                    if (remainingNs <= 0L) {
                        Jvm.warn().on(getClass(), "Timed out after " + waitTimeoutMs
                                + " ms waiting for " + countOtherThreadActiveOperations(caller)
                                + " active document operation(s) to complete before closing queue " + path
                                + "; deferring queue teardown");
                        queueTeardownDeferred = true;
                        break;
                    }
                    final long waitMs = remainingNs / 1_000_000L;
                    final int waitNs = (int) (remainingNs % 1_000_000L);
                    try {
                        closeDrainLock.wait(waitMs, waitNs);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        // The writer may have finished while the closer was reacquiring the lock.
                        final int active = countOtherThreadActiveOperations(caller);
                        if (active == 0)
                            break;
                        Jvm.warn().on(getClass(), "Interrupted while waiting for "
                                + active
                                + " active document operation(s) to complete before closing queue " + path
                                + "; deferring queue teardown");
                        queueTeardownDeferred = true;
                        break;
                    }
                }
                if (!queueTeardownCompleted && !hasOtherThreadActiveOperation(caller)) {
                    queueTeardownCompleted = true;
                    finishNow = true;
                }
            }
        }
        if (finishNow) {
            finishQueueClose();
        }
    }

    private void finishQueueClose() {
        synchronized (metaStoreMap) {
            metaStoreMapClosed = true;
            metaStoreMap.values().forEach(Closeable::closeQuietly);
            metaStoreMap.clear();
        }
        final List<Closeable> toClose;
        synchronized (closers) {
            toClose = new ArrayList<>(closers);
            closers.clear();
        }
        toClose.forEach(Closeable::closeQuietly);
        synchronized (closers) {
            closers.forEach(Closeable::closeQuietly);
            closers.clear();

            // must be closed after closers.
            closeQuietly(
                    createAppenderCondition,
                    directoryListing,
                    lastAcknowledgedIndexReplicated,
                    lastIndexReplicated,
                    lastIndexMSynced,
                    writeLock,
                    appendLock,
                    pool,
                    metaStore);
            closeQuietly(storeSupplier);
        }

        // close it if we created it.
        if (eventLoop instanceof OnDemandEventLoop)
            eventLoop.close();
    }

    /**
     * Ensures that resources are properly closed during finalization if they were not closed earlier.
     *
     * @throws Throwable if there is an error during finalization
     */
    @SuppressWarnings({"deprecation", "removal"})
    @Override
    protected void finalize() throws Throwable {
        super.finalize();
        warnAndCloseIfNotClosed();
    }

    /**
     * Closes the specified {@link SingleChronicleQueueStore}.
     *
     * @param store the store to close, may be null
     */
    public final void closeStore(@Nullable SingleChronicleQueueStore store) {
        if (store != null)
            this.pool.closeStore(store);
    }

    /**
     * Returns the current cycle based on the roll cycle, time provider, and epoch.
     *
     * @return the current cycle
     */
    @Override
    public final int cycle() {
        return cycleCalculator.currentCycle(rollCycle, time, epoch);
    }

    /**
     * Returns the current cycle using a specified time provider.
     *
     * @param timeProvider the TimeProvider to use for cycle calculation
     * @return the current cycle
     */
    public final int cycle(TimeProvider timeProvider) {
        return cycleCalculator.currentCycle(rollCycle, timeProvider, epoch);
    }

    /**
     * Returns the first index of the queue. If the first cycle is not available, returns Long.MAX_VALUE.
     *
     * @return the first index of the queue
     */
    @Override
    public long firstIndex() {
        final int cycle = firstPublishedCycle();
        if (cycle == UNSET_CYCLE)
            return Long.MAX_VALUE;

        return rollCycle().toIndex(cycle, 0);
    }

    /**
     * Returns the last index in the queue. This is a slow implementation that uses
     * a {@link ExcerptTailer} to find the last non-metadata document.
     *
     * @return the last index in the queue, or -1 if no documents are found
     */
    @Override
    public long lastIndex() {
        // This is a slow implementation that gets a Tailer/DocumentContext to find the last index
        try (final ExcerptTailer tailer = createTailer().direction(BACKWARD).toEnd()) {
            while (true) {
                try (final DocumentContext documentContext = tailer.readingDocument()) {
                    if (documentContext.isPresent()) {
                        if (!documentContext.isMetaData())
                            return documentContext.index();
                    } else {
                        return -1;
                    }
                }
            }
        }
    }

    /**
     * This method creates a tailer and count the number of messages between the start of the queue ( see @link firstIndex() )  and the end.
     *
     * @return the number of messages in the queue
     */
    @Override
    public long entryCount() {
        try (final ExcerptTailer tailer = createTailer()) {
            tailer.toEnd();
            long lastIndex = tailer.index();
            if (lastIndex == 0)
                return 0;
            return countExcerpts(firstIndex(), lastIndex);
        }
    }

    /**
     * Returns the list of files in the queue's directory.
     *
     * @return an array of file names in the directory, or null if an error occurs
     */
    @Nullable
    String[] getList() {
        return path.list();
    }

    /**
     * Sets the first and last cycle values based on the current system time and the directory listing.
     * The directory listing is refreshed if necessary, either periodically or forced based on the time.
     */
    private void setFirstAndLastCycle() {
        long now = time.currentTimeMillis();
        if (now <= directoryListing.lastRefreshTimeMS()) {
            return;
        }

        boolean force = now - directoryListing.lastRefreshTimeMS() >= forceDirectoryListingRefreshIntervalMs;
        directoryListing.refresh(force);
    }

    /**
     * Returns the first cycle available in the queue by setting the first and last cycle
     * and then retrieving the minimum created cycle from the directory listing.
     *
     * @return the first cycle in the queue
     */
    @Override
    public int firstCycle() {
        final int firstCycle = firstPublishedCycle();
        return firstCycle == UNSET_CYCLE ? Integer.MAX_VALUE : firstCycle;
    }

    // firstCycle() returns Integer.MAX_VALUE for both an empty queue and a real roll at that cycle.
    // Use UNSET_CYCLE internally so we can tell the two cases apart.
    int firstPublishedCycle() {
        setFirstAndLastCycle();
        return directoryListing.getMinCreatedCycle();
    }

    /** Returns the first cycle from one directory snapshot without updating table-store metadata. */
    int firstCycleInDirectory() {
        try (FileSystemDirectoryListing listing = new FileSystemDirectoryListing(path, fileNameToCycleFunction(), time)) {
            listing.refresh(true);
            return listing.getMinCreatedCycle();
        }
    }

    int firstPublishedCycleWithoutRefresh() {
        return directoryListing.getMinCreatedCycle();
    }

    /**
     * allows the appenders to inform the queue that they have rolled
     *
     * @param cycle the cycle the appender has rolled to
     */
    void onRoll(int cycle) {
        directoryListing.onRoll(cycle);
    }

    /**
     * Refreshes the directory listing when necessary and returns the highest cycle published by the queue. Closed
     * historical rolls may be removed, but the published maximum cannot move backwards while Queue metadata remains.
     *
     * @return the highest published cycle, or {@code Integer.MIN_VALUE} if no cycles have been published
     * @throws IllegalStateException if a writable directory refresh finds that the published maximum is missing
     *                               while Queue metadata remains
     */
    @Override
    public int lastCycle() {
        setFirstAndLastCycle();
        final int lastCycle = directoryListing.getMaxCreatedCycle();
        return lastCycle == UNSET_CYCLE ? Integer.MIN_VALUE : lastCycle;
    }

    /**
     * Returns the latest cycle published by a cooperating writer without the periodic filesystem
     * refresh performed by {@link #lastCycle()}. This distinction keeps the append hot path from
     * scanning the queue directory.
     *
     * @return the latest UInt31 cycle, or {@link MarshallableOut#UNSET_CYCLE} if none is published
     */
    int lastPublishedCycle() {
        return directoryListing.getMaxCreatedCycle();
    }

    boolean cycleFileExists(final int cycle) {
        return dateCache.resourceFor(cycle).path.isFile();
    }

    /**
     * Returns the consumer that handles {@link BytesRingBufferStats}.
     *
     * @return the consumer for ring buffer statistics
     */
    @NotNull
    public Consumer<BytesRingBufferStats> onRingBufferStats() {
        return this.onRingBufferStats;
    }

    /**
     * Returns the block size used by the queue.
     *
     * @return the block size
     */
    public long blockSize() {
        return this.blockSize;
    }

    /**
     * Returns the overlap size for memory mapping.
     *
     * @return the overlap size
     */
    public long overlapSize() {
        return this.overlapSize;
    }

    /**
     * Returns the {@link WireType} used by the queue.
     *
     * @return the WireType
     */
    @NotNull
    @Override
    public WireType wireType() {
        return wireType;
    }

    /**
     * Returns the buffer capacity used by the queue.
     *
     * @return the buffer capacity
     */
    public long bufferCapacity() {
        return this.bufferCapacity;
    }

    /**
     * Creates a {@link MappedFile} for the given file. The mapped file is created using the
     * block size and overlap size for memory mapping. Sync mode is also set for the file.
     *
     * @param file the file to map
     * @return the MappedFile instance
     * @throws FileNotFoundException if the file cannot be found
     */
    @NotNull
    @PackageLocal
    MappedFile mappedFile(File file) throws FileNotFoundException {
        long chunkSize = OS.pageAlign(blockSize);
        final MappedFile mappedFile = MappedFile.of(file, chunkSize, overlapSize, readOnly);
        mappedFile.syncMode(syncMode);
        if (minFreeDiskSpaceBytes > 0L && !readOnly) {
            return new AdmissionMappedFile(mappedFile, this);
        }
        return mappedFile;
    }

    /**
     * Returns the configured opt-in minimum usable disk-space admission threshold in bytes,
     * or {@code 0} when disabled.
     *
     * @return minimum usable disk space in bytes required before new roll or chunk allocation
     */
    public long minFreeDiskSpaceBytes() {
        return minFreeDiskSpaceBytes;
    }

    void checkDiskSpaceAdmission(@NotNull File target, @NotNull String operation) {
        if (minFreeDiskSpaceBytes <= 0L || readOnly)
            return;
        final long usable = usableDiskSpaceProvider.applyAsLong(target);
        if (usable < minFreeDiskSpaceBytes) {
            throw new IORuntimeException("Insufficient usable disk space for " + operation
                    + " of " + target + ": usable=" + usable
                    + " bytes, minFreeDiskSpaceBytes=" + minFreeDiskSpaceBytes + " bytes");
        }
    }

    /**
     * Returns whether the queue is in read-only mode.
     *
     * @return true if the queue is read-only, false otherwise
     */
    boolean isReadOnly() {
        return readOnly;
    }

    /**
     * Returns a string representation of the queue, showing the source ID and file path.
     *
     * @return a string representation of the queue
     */
    @NotNull
    @Override
    public String toString() {
        return this.getClass().getSimpleName() + "{" +
                "sourceId=" + sourceId +
                ", file=" + path +
                '}';
    }

    /**
     * Returns the {@link TimeProvider} used by the queue.
     *
     * @return the TimeProvider
     */
    @NotNull
    public TimeProvider time() {
        return time;
    }

    /**
     * Creates a function that converts a file name into a cycle by parsing the name and removing the suffix.
     *
     * @return a function that converts a file name to a cycle
     */
    @NotNull
    private ToIntFunction<String> fileNameToCycleFunction() {
        return name -> dateCache.parseCount(name.substring(0, name.length() - SUFFIX.length()));
    }

    /**
     * Parses the numeric cycle represented by a roll filename using this Queue's persisted roll
     * geometry. Callers must not infer cycle order from lexical filename order.
     *
     * @param file a {@code .cq4} roll file
     * @return the numeric cycle encoded by the filename
     */
    public int cycleForFile(@NotNull File file) {
        final String name = file.getName();
        if (!name.endsWith(SUFFIX))
            throw new IllegalArgumentException("Not a Queue roll file: " + file);
        return fileNameToCycleFunction().applyAsInt(name);
    }

    /**
     * Removes the specified {@link StoreTailer} from the close listeners.
     *
     * @param storeTailer the StoreTailer to remove
     */
    void removeCloseListener(final StoreTailer storeTailer) {
        synchronized (closers) {
            closers.remove(storeTailer);
        }
    }

    /**
     * Returns the metadata store used by the queue.
     *
     * @return the TableStore for metadata
     */
    public TableStore<SCQMeta> metaStore() {
        return metaStore;
    }

    static NavigableMap<String, Long> selectNamedTailerIndexes(Map<String, Long> metadataIndexes) {
        final NavigableMap<String, Long> result = new TreeMap<>();
        metadataIndexes.forEach((namedTailer, index) -> {
            if (isInternalNamedTailerMetadata(metadataIndexes, namedTailer))
                return;
            result.put(namedTailer, index);
            if (hasMetadataShapedSuffix(namedTailer))
                Jvm.warn().on(SingleChronicleQueue.class,
                        "Named tailer id '" + namedTailer + "' uses a metadata-shaped suffix "
                                + "'.lock' or '.version'. It remains in this snapshot for safe retention; "
                                + "consider migrating its committed position to an unambiguous id.");
        });
        return result;
    }

    private static boolean isInternalNamedTailerMetadata(Map<String, Long> metadataIndexes,
                                                          String candidate) {
        final String suffix;
        if (candidate.endsWith(".lock"))
            suffix = ".lock";
        else if (candidate.endsWith(".version"))
            suffix = ".version";
        else
            return false;

        final String owner = candidate.substring(0, candidate.length() - suffix.length());
        if (!owner.startsWith(REPLICATED_NAMED_TAILER_PREFIX)
                || !containsKeyIgnoreCase(metadataIndexes, owner))
            return false;

        // Older releases allowed a replicated tailer whose primary id collided with this record.
        // Its own lock and version records make that legacy registration distinguishable.
        return !containsKeyIgnoreCase(metadataIndexes, candidate + ".lock")
                || !containsKeyIgnoreCase(metadataIndexes, candidate + ".version");
    }

    private static boolean containsKeyIgnoreCase(Map<String, Long> metadataIndexes, String candidate) {
        for (String persistedKey : metadataIndexes.keySet()) {
            if (persistedKey.equalsIgnoreCase(candidate))
                return true;
        }
        return false;
    }

    /**
     * Resets an existing non-replicated named tailer's committed index to {@code 0} so retention no
     * longer pins rolls behind it. Park only while the queue is quiescent; an active owner can
     * overwrite the reset. On restart the tailer resumes from {@code firstIndex()}, discarding
     * any rolls deleted below that floor.
     * <p>
     * Replicated ids (lowercase {@link #REPLICATED_NAMED_TAILER_PREFIX}) return
     * {@link NamedTailerParkResult#REFUSED_REPLICATED} without change; reserved suffixes or
     * non-canonical prefix casing throw {@link IllegalArgumentException}.
     *
     * @param name the named-tailer id to park
     * @return the outcome of the parking attempt
     * @throws NullPointerException     if {@code name} is {@code null}
     * @throws IllegalArgumentException if {@code name} has a reserved metadata suffix or a
     *                                  non-canonical case variant of the replicated prefix
     */
    public NamedTailerParkResult parkNamedTailer(String name) {
        Objects.requireNonNull(name, "name");
        validateParkableNamedTailerId(name);
        if (name.startsWith(REPLICATED_NAMED_TAILER_PREFIX))
            return NamedTailerParkResult.REFUSED_REPLICATED;
        try (final ScopedResource<Bytes<Void>> bytesTl = acquireBytesScoped()) {
            Bytes<Void> bytes = bytesTl.get().clear().append("index.").append(name);
            LongValue longValue = tableStoreAcquireOrGet(bytes, 0, false);
            if (longValue == null)
                return NamedTailerParkResult.NOT_FOUND;
            longValue.setOrderedValue(0);
            return NamedTailerParkResult.PARKED;
        }
    }

    private static boolean hasMetadataShapedSuffix(String value) {
        return endsWithIgnoreCase(value, ".lock") || endsWithIgnoreCase(value, ".version");
    }

    private static boolean endsWithIgnoreCase(String value, String suffix) {
        return value != null
                && value.length() >= suffix.length()
                && value.regionMatches(true, value.length() - suffix.length(), suffix, 0, suffix.length());
    }

    private static boolean startsWithIgnoreCase(String value, String prefix) {
        return value != null
                && value.length() >= prefix.length()
                && value.regionMatches(true, 0, prefix, 0, prefix.length());
    }

    private static void validateParkableNamedTailerId(String id) {
        if (hasMetadataShapedSuffix(id))
            throw reservedNamedTailerIdException(id);
        if (startsWithIgnoreCase(id, REPLICATED_NAMED_TAILER_PREFIX)
                && !id.startsWith(REPLICATED_NAMED_TAILER_PREFIX))
            throw new IllegalArgumentException("Invalid named tailer id '" + id + "': replicated tailer ids "
                    + "must use the canonical lowercase prefix '" + REPLICATED_NAMED_TAILER_PREFIX + "'");
    }

    private static IllegalArgumentException reservedNamedTailerIdException(String id) {
        return new IllegalArgumentException("Invalid named tailer id '" + id + "': the suffixes "
                + "'.lock' and '.version' are reserved in any letter case. Tailer state is kept under the metadata "
                + "keys 'index.<id>', 'index.<id>.lock' and 'index.<id>.version', so this id "
                + "would collide with the metadata of the tailer named '"
                + id.substring(0, id.lastIndexOf('.')) + "'");
    }

    /**
     * Puts a new value in the table store for the given key and index. If the index is Long.MIN_VALUE,
     * it sets the value as volatile, otherwise, it sets the max value.
     *
     * @param key   the key for the entry in the table store
     * @param index the index value to set
     */
    public void tableStorePut(CharSequence key, long index) {
        LongValue longValue = tableStoreAcquire(key, index);
        if (longValue == null) return;
        if (index == Long.MIN_VALUE)
            longValue.setVolatileValue(index);
        else
            longValue.setMaxValue(index);
    }

    /**
     * Acquires a {@link LongValue} from the table store for the given key, creating a new one
     * if necessary. If the key does not exist, a new LongValue is created with the default value.
     *
     * @param key          the key for the entry
     * @param defaultValue the default value to use if the key does not exist
     * @return the acquired LongValue, or null if an error occurs
     */
    @Nullable
    protected LongValue tableStoreAcquire(CharSequence key, long defaultValue) {
        return tableStoreAcquireOrGet(key, defaultValue, true);
    }

    /**
     * Acquires or reads a {@link LongValue} from the queue metadata table.
     *
     * @param key            the table-store key
     * @param defaultValue   the default value to use when creating a missing key
     * @param createIfAbsent whether a missing key should be created
     * @return the existing or newly-created {@link LongValue}, or {@code null} when the key is missing
     * and {@code createIfAbsent} is {@code false}
     */
    protected LongValue tableStoreAcquireOrGet(CharSequence key, long defaultValue, boolean createIfAbsent) {
        try (final ScopedResource<Bytes<Void>> bytesTl = acquireBytesScoped()) {
            BytesStore<?, ?> keyBytes = asBytes(key, bytesTl.get());
            LongValue cached = metaStoreMap.get(keyBytes);
            if (cached != null && !cached.isClosed())
                return cached;

            // Acquire the file lock before the cache monitor so a waiting writer cannot block the lock owner
            // until timeout. Read-only mappings cannot acquire an exclusive write lock.
            return readOnly
                    ? bindTableStoreValue(key, keyBytes, defaultValue, createIfAbsent)
                    : metaStore.doWithExclusiveLock(table -> bindTableStoreValue(key, keyBytes, defaultValue, createIfAbsent));
        }
    }

    private LongValue bindTableStoreValue(CharSequence key, BytesStore<?, ?> keyBytes, long defaultValue, boolean createIfAbsent) {
        synchronized (metaStoreMap) {
            if (metaStoreMapClosed)
                throw new ClosedIllegalStateException("Queue is closing: " + path);
            // Recheck after waiting; a closed handle must be rebound to the persisted value rather than reused.
            LongValue cached = metaStoreMap.get(keyBytes);
            if (cached != null && !cached.isClosed())
                return cached;

            LongValue value = createIfAbsent
                    ? metaStore.acquireValueFor(key, defaultValue)
                    : metaStore.getValueFor(key);
            if (value == null)
                return null;
            // Copy from readPosition() using byte length; char counts truncate encoded keys and offset 0 includes consumed bytes.
            int length = Math.toIntExact(keyBytes.readRemaining());
            HeapBytesStore<byte[]> copy = HeapBytesStore.wrap(new byte[length]);
            copy.write(0, keyBytes, keyBytes.readPosition(), length);
            metaStoreMap.put(copy, value);
            return value;
        }
    }

    LongValue tableStoreAcquireWithExclusiveLock(CharSequence key, long defaultValue) {
        try (ScopedResource<Bytes<Void>> bytes = acquireBytesScoped()) {
            LongValue value = metaStoreMap.get(asBytes(key, bytes.get()));
            // Treat a closed cached handle (e.g. EOF watermark) as a miss so it gets reacquired.
            if (value != null && !value.isClosed())
                return value;
        }

        // Named tailers in other JVMs use the same file lock. A cache miss waits for that lock
        // outside the cache monitor and fails if the metadata lock timeout expires.
        // Once locked, tableStoreAcquire rechecks the cache before binding or creating the entry.
        return metaStore.doWithExclusiveLock(table -> tableStoreAcquire(key, defaultValue));
    }

    /**
     * Gets the stored value. A writable queue creates a missing key with the initial
     * value {@link Long#MIN_VALUE}. A subsequent read-only reopen can read that value.
     *
     * @param key the metadata entry to read
     * @return the stored value, including {@link Long#MIN_VALUE} for a newly created key
     * @throws IllegalStateException if an existing read-only metadata file has no such key
     */
    public long tableStoreGet(CharSequence key) {
        LongValue longValue = tableStoreAcquire(key, Long.MIN_VALUE);
        if (longValue == null) return Long.MIN_VALUE;
        return longValue.getVolatileValue();
    }

    /**
     * Converts a {@link CharSequence} key into a {@link BytesStore}. If the key is already
     * a BytesStore, it is cast, otherwise the key is appended to a Bytes instance.
     *
     * @param key   the key to convert
     * @param bytes the Bytes instance used for conversion
     * @return the BytesStore representation of the key
     */
    @SuppressWarnings("unchecked")
    private BytesStore<?, Void> asBytes(CharSequence key, Bytes<Void> bytes) {
        return key instanceof BytesStore
                ? ((BytesStore<?, Void>) key)
                : bytes.append(key);
    }

    /**
     * A cached structure that stores cycle-related information, including the directory modification count
     * and a map of cycle numbers to files.
     */
    private static final class CachedCycleTree {
        private final long directoryModCount;
        private final NavigableMap<Long, File> cachedCycleTree;
        private final NavigableSet<Long> cachedCycles;

        /**
         * Constructs a CachedCycleTree with the specified directory modification count and cached cycle tree.
         *
         * @param directoryModCount the modification count of the directory
         * @param cachedCycleTree   the cached map of cycles to files
         * @param cachedCycles      the parsed Queue cycles represented by the files
         */
        CachedCycleTree(final long directoryModCount,
                        final NavigableMap<Long, File> cachedCycleTree,
                        final NavigableSet<Long> cachedCycles) {
            this.directoryModCount = directoryModCount;
            this.cachedCycleTree = cachedCycleTree;
            this.cachedCycles = cachedCycles;
        }
    }

    /**
     * StoreSupplier is responsible for supplying {@link SingleChronicleQueueStore} instances
     * for specific cycles. It manages the mapping of files to memory and caches these mappings.
     * This class also handles the creation and retrieval of stores for different cycles.
     */
    class StoreSupplier extends AbstractCloseable implements WireStoreSupplier {

        // A cached tree structure to store cycle-related data.
        private final AtomicReference<CachedCycleTree> cachedTree = new AtomicReference<>();

        private final AtomicReference<RollCycleEncodeSequence.TailPosition> queueTail =
                Jvm.getBoolean(RollCycleEncodeSequence.VERIFY_WRITE_POSITION) &&
                        RollCycleEncodeSequence.READER_LOOKUP.equals(Jvm.getProperty(RollCycleEncodeSequence.SPARSE_TAIL_LOOKUP))
                        ? new AtomicReference<>() : null;

        // A cache for managing MappedFile and MappedBytes, used to map files into memory.
        private final ReferenceCountedCache<File, MappedFile, MappedBytes, IOException> mappedFileCache;

        // Indicates whether the queue path exists on disk.
        private boolean queuePathExists;

        /**
         * Constructor for StoreSupplier. It initializes the mapped file cache
         * and disables single-threaded checks.
         */
        private StoreSupplier() {
            mappedFileCache = new ReferenceCountedCache<>(
                    MappedBytes::mappedBytes,
                    SingleChronicleQueue.this::mappedFile);
            singleThreadedCheckDisabled(true);
        }

        /**
         * Acquires a {@link SingleChronicleQueueStore} for the specified cycle.
         * If the store doesn't exist and the strategy is {@link CreateStrategy.CREATE}, it will create a new store.
         *
         * @param cycle          the cycle to acquire the store for
         * @param createStrategy the strategy for creating or reading the store
         * @return the acquired SingleChronicleQueueStore or null if the store doesn't exist and the strategy is not CREATE
         * @throws IOException      in case of IO errors
         * @throws TimeoutException if acquiring the store times out
         */
        @Override
        public SingleChronicleQueueStore acquire(int cycle, CreateStrategy createStrategy) {
            throwExceptionIfClosed();

            SingleChronicleQueue that = SingleChronicleQueue.this;
            @NotNull final RollingResourcesCache.Resource dateValue = that
                    .dateCache.resourceFor(cycle);
            MappedBytes mappedBytes = null;
            SingleChronicleQueueStore wireStore = null;
            boolean failed = true;
            try {
                File path = dateValue.path;

                directoryListing.refresh(false);
                if (createStrategy != CreateStrategy.CREATE &&
                        (cycle > directoryListing.getMaxCreatedCycle()
                                || cycle < directoryListing.getMinCreatedCycle()
                                || !path.exists())) {
                    failed = false;
                    return null;
                }

                throwExceptionIfClosed();
                if (createStrategy == CreateStrategy.CREATE && !path.exists()) {
                    if (minFreeDiskSpaceBytes > 0L && !readOnly) {
                        checkDiskSpaceAdmission(path, "new roll file");
                    }
                    if (!dateValue.pathExists)
                        PrecreatedFiles.renamePreCreatedFileToRequiredFile(path);
                }

                dateValue.pathExists = true;

                try {
                    mappedBytes = mappedFileCache.get(path);
                } catch (FileNotFoundException e) {
                    if (!Files.notExists(path.toPath()))
                        throw e;
                    // A reader must not recreate a roll that vanished during acquisition.
                    if (createStrategy != CreateStrategy.CREATE)
                        return null;
                    createFile(path);
                    mappedBytes = mappedFileCache.get(path);
                }
                if (createStrategy == CreateStrategy.REINITIALIZE_EXISTING && !path.isFile()) {
                    mappedBytes.close();
                    mappedFileCache.remove(path);
                    return null;
                }
                mappedBytes.singleThreadedCheckDisabled(true);
                mappedBytes.chunkCount(chunkCount);

//                pauseUnderload();

                if (SHOULD_CHECK_CYCLE && cycle != rollCycle.current(time, epoch)) {
                    Jvm.warn().on(getClass(), new Exception("Creating cycle which is not the current cycle"));
                }
                queuePathExists = true;
                Wire wire = wireType.apply(mappedBytes);
                wire.pauser(pauserSupplier.get());
                wire.headerNumber(rollCycle.toIndex(cycle, 0));

                try {
                    if (!readOnly && createStrategy == CreateStrategy.CREATE && wire.writeFirstHeader()) {
                        // implicitly reserves the wireStore for this StoreSupplier
                        wireStore = storeFactory.apply(that, wire);

                        createIndexThenUpdateHeader(wire, cycle, wireStore);
                    } else {
                        try {
                            wire.readFirstHeader(timeoutMS, TimeUnit.MILLISECONDS);
                        } catch (TimeoutException e) {
                            File cycleFile = mappedBytes.mappedFile().file();

                            mappedBytes.close();
                            mappedBytes = null;
                            mappedFileCache.remove(path);

                            if (!readOnly && createStrategy != CreateStrategy.READ_ONLY && cycleFileRenamed != cycle) {
                                // Windows cannot rename a mapped file. Closing the bytes/cache can queue
                                // the unmapping, so finish pending releases before attempting recovery.
                                BackgroundResourceReleaser.releasePendingResources();
                                SingleChronicleQueueStore acquired = acquire(cycle, backupCycleFile(cycle, cycleFile));

                                if (acquired == null)
                                    throw e;

                                failed = false;
                                return acquired;
                            }

                            if (Jvm.debug().isEnabled(SingleChronicleQueue.class)) {
                                Jvm.debug().on(SingleChronicleQueue.class, "Cycle file not ready: " + cycleFile.getAbsolutePath());
                            }
                            failed = false;
                            return null;
                        }

                        final ValueIn valueIn = readWireStoreValue(wire);
                        wireStore = valueIn.typedMarshallable();
                    }
                } catch (InternalError e) {
                    printMappingDiagnostics(mappedBytes, e);
                    throw e;
                }
                if (queueTail != null && wireStore.indexing.sequence.readerTailLookup)
                    wireStore.indexing.sequence.shareTailPosition(mappedBytes.mappedFile(), queueTail);
                failed = false;
                return wireStore;

            } catch (@NotNull TimeoutException | IOException e) {
                throw Jvm.rethrow(e);
            } finally {
                if (failed) {
                    // A returned store holds reservations beyond its provisional mappedBytes, so close the store itself.
                    if (wireStore != null)
                        Closeable.closeQuietly(wireStore);
                    else
                        // If acquisition fails before returning a store, release the provisional mappedBytes here.
                        Closeable.closeQuietly(mappedBytes);
                }
            }
        }

        private void printMappingDiagnostics(MappedBytes mappedBytes, InternalError failure) {
            try {
                if (mappedBytes.refCount() > 0 && ((Bytes<?>) mappedBytes).bytesStore() != null) {
                    long pos = ((Bytes<?>) mappedBytes).bytesStore().addressForRead(0);
                    Jvm.warn().on(SingleChronicleQueue.class, "Mapping diagnostic: pos=" + Long.toHexString(pos));
                }
                if (!OS.isLinux())
                    return;
                try (BufferedReader br = new BufferedReader(new InputStreamReader(new FileInputStream("/proc/self/maps")))) {
                    for (String line; (line = br.readLine()) != null; )
                        if (line.contains(".cq4"))
                            Jvm.warn().on(SingleChronicleQueue.class, "Mapping diagnostic: " + line);
                }
            } catch (IOException | RuntimeException | InternalError diagnosticFailure) {
                // Diagnostics must not hide the native failure or bypass acquisition cleanup.
                failure.addSuppressed(diagnosticFailure);
            }
        }

        /**
         * Reads the value of the wire store from the wire. Ensures the first message
         * is the header, and throws an exception if the header is not present.
         *
         * @param wire the Wire to read from
         * @return the ValueIn object containing the wire store value
         * @throws StreamCorruptedException if the first message is not the header
         */
        @NotNull
        private ValueIn readWireStoreValue(@NotNull Wire wire) throws StreamCorruptedException {
            try (ScopedResource<StringBuilder> stlSb = Wires.acquireStringBuilderScoped()) {
                StringBuilder name = stlSb.get();
                ValueIn valueIn = wire.readEventName(name);
                if (!StringUtils.isEqual(name, MetaDataKeys.header.name())) {
                    throw new StreamCorruptedException("The first message should be the header, was " + name);
                }
                return valueIn;
            }
        }

        /**
         * Renames an unacquirable cycle file to a backup file with a discard suffix, and attempts to recreate the segment.
         *
         * @param cycle     the cycle number
         * @param cycleFile the file that couldn't be acquired
         * @return the strategy to either create a new file or use it as read-only
         */
        private CreateStrategy backupCycleFile(int cycle, File cycleFile) {
            File cycleFileDiscard = new File(cycleFile.getParentFile(),
                    String.format("%s-%d%s", cycleFile.getName(), System.currentTimeMillis(), DISCARD_FILE_SUFFIX));
            boolean success = cycleFile.renameTo(cycleFileDiscard);

            // Back-pressure against renaming same cycle multiple times from single queue
            if (success)
                cycleFileRenamed = cycle;

            Jvm.warn().on(SingleChronicleQueue.class, "Renamed un-acquirable segment file to " +
                    cycleFileDiscard.getAbsolutePath() + ": " + success);

            return success ? CreateStrategy.CREATE : CreateStrategy.READ_ONLY;
        }

        /**
         * This method initializes the index for the wire store and updates the header.
         * It ensures that all data structures are properly prepared before publishing the initial header.
         * It also notifies the directory listing of the new file creation.
         *
         * @param wire      the Wire object used for writing
         * @param cycle     the cycle number for which the index is created
         * @param wireStore the wire store for the current cycle
         */
        @SuppressWarnings("deprecation")
        private void createIndexThenUpdateHeader(Wire wire, int cycle, SingleChronicleQueueStore wireStore) {
            // Should very carefully prepare all data structures before publishing initial header
            wire.usePadding(wireStore.dataVersion() > 0);
            wire.padToCacheAlign();
            long headerEndPos = wire.bytes().writePosition();
            wireStore.initIndex(wire);
            wire.updateFirstHeader(headerEndPos);
            wire.bytes().writePosition(SPB_HEADER_SIZE);

            // allow directoryListing to pick up the file immediately
            directoryListing.onFileCreated(path, cycle);
        }

        /**
         * Closes the StoreSupplier by releasing the mapped file cache resources.
         */
        @Override
        protected void performClose() {
            mappedFileCache.close();
        }

        /**
         * Creates a new file at the specified path. If the parent directory does not exist, it is created.
         *
         * @param path the path of the file to create
         */
        private void createFile(final File path) {
            try {
                File dir = path.getParentFile();
                if (!dir.exists())
                    dir.mkdirs();

                if (!path.createNewFile()) {
                    Jvm.warn().on(getClass(), "unable to create a file at " + path.getAbsolutePath());
                }
            } catch (IOException ex) {
                Jvm.warn().on(getClass(), "unable to create a file at " + path.getAbsolutePath(), ex);
            }
        }

        /**
         * Returns a map of cycle files in the current directory. If necessary, it refreshes
         * the directory listing and updates the cache.
         *
         * @param force whether to forcefully refresh the directory listing
         * @return a NavigableMap of cycle numbers and their corresponding files
         */
        @NotNull
        private CachedCycleTree cycleTreeSnapshot(final boolean force) {
            return cycleTreeSnapshot(force, false);
        }

        @NotNull
        private CachedCycleTree cycleTreeSnapshot(final boolean force, final boolean failOnForeignFile) {

            final File parentFile = path;

            // use pre-calculated result in case where queue dir existed when StoreSupplier was constructed
            if (!queuePathExists && !parentFile.exists())
                throw new IllegalStateException("parentFile=" + parentFile.getName() + " does not exist");

            CachedCycleTree cachedValue = cachedTree.get();
            final long directoryModCount = directoryListing.modCount();
            if (force || (cachedValue == null || directoryModCount == -1 || directoryModCount > cachedValue.directoryModCount)) {

                final RollingResourcesCache dateCache = SingleChronicleQueue.this.dateCache;
                final NavigableMap<Long, File> tree = new TreeMap<>();
                final NavigableSet<Long> cycles = new TreeSet<>();

                final File[] files = parentFile.listFiles((File file) -> file.getPath().endsWith(SUFFIX) && file.isFile());
                if (files != null) {
                    for (File file : files) {
                        final String rollName = fileToText().apply(file);
                        final int cycle;
                        final long orderingKey;
                        try {
                            cycle = dateCache.parseCount(rollName);
                            orderingKey = dateCache.toLong(file);
                        } catch (RuntimeException e) {
                            if (failOnForeignFile || !(e instanceof DateTimeParseException || e.getCause() instanceof DateTimeParseException))
                                throw e;
                            // a *.cq4 file whose name is not a cycle, e.g. a backup copy, is not part of the queue
                            TableDirectoryListing.skipForeignFile(parentFile, file.getName(), foreignFileNames, e);
                            continue;
                        }
                        final String canonicalName = dateCache.resourceFor(cycle).text;
                        if (!rollName.equals(canonicalName))
                            throw new DateTimeException("Non-canonical roll name " + rollName
                                    + "; cycle " + cycle + " is " + canonicalName);
                        // Exact canonical inversion makes distinct physical names mapping to one cycle impossible.
                        cycles.add((long) cycle);

                        final File previous = tree.put(orderingKey, file);
                        if (previous != null)
                            throw new IllegalStateException("Roll files resolve to the same ordering key "
                                    + orderingKey + ": " + previous + " and " + file);
                    }
                }

                cachedValue = new CachedCycleTree(directoryModCount, tree, cycles);

                while (true) {
                    final CachedCycleTree existing = cachedTree.get();

                    if (existing != null && existing.directoryModCount > cachedValue.directoryModCount) {
                        break;
                    }

                    if (cachedTree.compareAndSet(existing, cachedValue)) {
                        break;
                    }
                    Jvm.nanoPause();
                }
            }

            return cachedValue;
        }

        @NotNull
        private NavigableMap<Long, File> cycleTree(final boolean force) {
            return cycleTreeSnapshot(force).cachedCycleTree;
        }

        private NavigableSet<Long> freshPhysicalCycles(boolean failOnForeignFile) {
            return new TreeSet<>(cycleTreeSnapshot(true, failOnForeignFile).cachedCycles);
        }

        private void evictCycleMapping(int cycle) {
            mappedFileCache.remove(dateCache.resourceFor(cycle).path);
        }

        /**
         * Finds the next cycle in the given direction. If the current cycle is no longer
         * present in the tree, it logs an error.
         *
         * @param currentCycle the current cycle
         * @param direction    the direction to move (FORWARD or BACKWARD)
         * @return the next cycle in the given direction
         */
        @Override
        public int nextCycle(int currentCycle, @NotNull TailerDirection direction) {
            throwExceptionIfClosed();

            if (direction == NONE)
                throw new AssertionError("direction is NONE");
            assert currentCycle >= 0 : "currentCycle=" + Integer.toHexString(currentCycle);
            NavigableMap<Long, File> tree = cycleTree(false);
            final File currentCycleFile = dateCache.resourceFor(currentCycle).path;

            // confirm the current cycle is in the min/max range, delay and refresh
            // a few times if not as this suggests files have been deleted
            directoryListing.refresh(false);
            if (currentCycle > directoryListing.getMaxCreatedCycle() ||
                    currentCycle < directoryListing.getMinCreatedCycle()) {
                for (int i = 0; i < 20; i++) {
                    Jvm.pause(10);
                    directoryListing.refresh(i > 1);
                    if (currentCycle <= directoryListing.getMaxCreatedCycle() &&
                            currentCycle >= directoryListing.getMinCreatedCycle()) {
                        break;
                    }
                }
            }

            // check that the current cycle is in the tree, do a hard refresh and retry if not
            Long key = dateCache.toLong(currentCycleFile);
            File file = tree.get(key);
            if (file == null) {
                tree = cycleTree(true);
                file = tree.get(key);
            }

            // The current cycle is no longer on disk, log an error
            if (file == null) {
                Jvm.error().on(SingleChronicleQueue.class, "The current cycle seems to have been deleted from under the queue, scanning to find the next remaining cycle, currentCycle=" + currentCycleFile);
            }

            switch (direction) {
                case FORWARD:
                    return toCycle(tree.higherEntry(key));
                case BACKWARD:
                    return toCycle(tree.lowerEntry(key));
                default:
                    throw new UnsupportedOperationException("Unsupported Direction");
            }
        }

        /**
         * Converts a map entry to a cycle number.
         *
         * @param entry the map entry
         * @return the cycle number, or -1 if the entry is null
         */
        private int toCycle(@Nullable Map.Entry<Long, File> entry) {
            if (entry == null || entry.getValue() == null)
                return -1;
            return dateCache.parseCount(fileToText().apply(entry.getValue()));
        }

        /**
         * Returns a set of cycles between the given lower and upper cycle numbers, inclusive.
         *
         * @param lowerCycle the lower cycle inclusive
         * @param upperCycle the upper cycle inclusive
         * @return the cycles between a range, inclusive
         */
        @Override
        public NavigableSet<Long> cycles(int lowerCycle, int upperCycle) {
            throwExceptionIfClosed();

            final NavigableSet<Long> cycles = cycleTreeSnapshot(false).cachedCycles;
            final NavigableSet<Long> selected = new TreeSet<>(
                    cycles.subSet((long) lowerCycle, true, (long) upperCycle, true));
            if (!selected.contains((long) lowerCycle) || !dateCache.resourceFor(lowerCycle).path.exists())
                throw new IllegalStateException("file not found for lowerCycle=" + lowerCycle);
            if (!selected.contains((long) upperCycle) || !dateCache.resourceFor(upperCycle).path.exists())
                throw new IllegalStateException("file not found for upperCycle=" + upperCycle);
            return selected;
        }

        /**
         * Determines if a {@link SingleChronicleQueueStore} can be reused based on its cycle
         * and the current directory listing.
         *
         * @param store the store to check
         * @return true if the store can be reused, false otherwise
         */
        @Override
        public boolean canBeReused(@NotNull SingleChronicleQueueStore store) {
            setFirstAndLastCycle();
            int cycle = store.cycle();
            return !store.isClosed() && cycle >= directoryListing.getMinCreatedCycle() && cycle <= directoryListing.getMaxCreatedCycle();
        }

    }
}
