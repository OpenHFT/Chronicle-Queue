/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.*;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.StackTrace;
import net.openhft.chronicle.core.annotation.UsedViaReflection;
import net.openhft.chronicle.core.io.AbstractCloseable;
import net.openhft.chronicle.core.io.ClosedIllegalStateException;
import net.openhft.chronicle.core.io.IORuntimeException;
import net.openhft.chronicle.core.threads.InterruptedRuntimeException;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.QueueSystemProperties;
import net.openhft.chronicle.queue.RollCycle;
import net.openhft.chronicle.queue.impl.ExcerptContext;
import net.openhft.chronicle.queue.impl.WireStorePool;
import net.openhft.chronicle.queue.impl.WireStoreSupplier;
import net.openhft.chronicle.queue.TailerDirection;
import net.openhft.chronicle.queue.impl.table.AbstractTSQueueLock;
import net.openhft.chronicle.queue.util.MicroTouched;
import net.openhft.chronicle.wire.*;
import net.openhft.chronicle.wire.domestic.InternalWire;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.EOFException;
import java.io.File;
import java.io.IOException;
import java.io.StreamCorruptedException;
import java.nio.BufferOverflowException;
import java.nio.file.Files;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.DateTimeException;
import java.util.NavigableSet;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import static net.openhft.chronicle.queue.impl.single.SingleChronicleQueue.WARN_SLOW_APPENDER_MS;
import static net.openhft.chronicle.queue.impl.single.DirectoryListing.UNSET_CYCLE;
import static net.openhft.chronicle.wire.Wires.*;

/**
 * This class represents an appender for a single chronicle queue, allowing for appending
 * excerpts to the queue. It manages the cycle of the queue, lock handling, and the state
 * of the wire and store.
 */
class StoreAppender extends AbstractCloseable
        implements ExcerptAppender, ExcerptContext, InternalAppender, MicroTouched {

    /**
     * Keep track of where we've normalised EOFs to, so we don't re-do immutable, older cycles every time.
     * This is the key in the table-store where we store that information
     */
    private static final String NORMALISED_EOFS_TO_TABLESTORE_KEY = "normalisedEOFsTo";

    @NotNull
    private final SingleChronicleQueue queue;
    @NotNull
    private final WriteLock writeLock;
    private final WriteLock appendLock;

    @NotNull
    private final StoreAppenderContext context;
    private final WireStorePool storePool;
    private final boolean checkInterrupts;
    @UsedViaReflection
    private final Finalizer finalizer;
    @Nullable
    SingleChronicleQueueStore store;
    long lastPosition;
    private int cycle = Integer.MIN_VALUE;
    @Nullable
    private Wire wire;
    @Nullable
    private Wire wireForIndex;
    private MappedBytes exactIndexPreflightBytes;

    private long positionOfHeader = 0;
    private long lastIndex = Long.MIN_VALUE;
    private final boolean recoverSealedRolls = RecentRollBackfill.isEnabled();
    private SingleChronicleQueueStore lastExactStore;
    private Object lastExactFileKey;
    private long lastExactIndex;
    private long lastExactPosition;
    @Nullable
    private Pretoucher pretoucher = null;
    private MicroToucher microtoucher = null;
    private Wire bufferWire = null;
    @NotNull
    private ContextListenerState contextListenerState;
    private int lastOrdinaryContextCount = -1;
    private int count = 0;
    private final Object closeDrainLock = new Object();
    private volatile Thread activeDocumentOwner;
    private volatile int closeState;
    private volatile boolean teardownDeferred;
    private volatile boolean teardownCompleted;
    private volatile boolean teardownFinished;

    /**
     * Constructor for StoreAppender. Initializes the appender by finding the first open cycle
     * and setting up the appropriate resources for writing.
     *
     * @param queue           The chronicle queue to append to
     * @param storePool       The pool for managing wire stores
     * @param checkInterrupts Flag to indicate whether to check for interrupts during operations
     */
    StoreAppender(@NotNull final SingleChronicleQueue queue,
                  @NotNull final WireStorePool storePool,
                  final boolean checkInterrupts) {
        this.queue = queue;
        this.storePool = storePool;
        this.checkInterrupts = checkInterrupts;
        this.writeLock = queue.writeLock();
        this.appendLock = queue.appendLock();
        this.context = new StoreAppenderContext();
        this.contextListenerState = queue.newContextListenerState(this, context);
        this.finalizer = Jvm.isResourceTracing() ? new Finalizer() : null;

        try {
            int lastExistingCycle = queue.lastCycle();
            int firstCycle = queue.firstPublishedCycle();
            long start = System.nanoTime();
            int scannedCycle = Integer.MIN_VALUE;
            final WriteLock writeLock = this.queue.writeLock();
            writeLock.lock();
            try {
                // Process cycles and handle EOF markers
                if (firstCycle != UNSET_CYCLE) {
                    final ExistingCycles range = enumerateExistingCycles(false);
                    firstCycle = range.first;
                    lastExistingCycle = range.last;
                    final NavigableSet<Long> existingCycles = range.cycles;
                    // Backing down until EOF-ed cycle is encountered
                    for (long existingCycle : existingCycles.descendingSet()) {
                        final int eofCycle = Math.toIntExact(existingCycle);
                        setCycle2(eofCycle, WireStoreSupplier.CreateStrategy.READ_ONLY);
                        if (wire == null)
                            break;
                        if (cycleHasEOF()) {
                            // Make sure all older cycles have EOF marker
                            if (eofCycle > firstCycle)
                                normaliseEOFs0(eofCycle);

                            // If first non-EOF file is in the past, it's possible it will be replicated/backfilled to
                            final Long nextExistingCycle = existingCycles.higher(existingCycle);
                            if (nextExistingCycle != null)
                                setCycle2(Math.toIntExact(nextExistingCycle),
                                        WireStoreSupplier.CreateStrategy.READ_ONLY);
                            break;
                        }
                    }
                    if (!recoverSealedRolls && wire != null)
                        resetPosition();
                    scannedCycle = cycle;

                    // Don't hold the back-scan's store open; the first write re-acquires it
                    releaseParkedStore();
                    cycle = scannedCycle; // retain the forward floor without retaining its mapping
                }
            } finally {
                writeLock.unlock();
                long tookMillis = (System.nanoTime() - start) / 1_000_000;
                if (tookMillis > WARN_SLOW_APPENDER_MS || (lastExistingCycle >= 0 && scannedCycle != lastExistingCycle))
                    Jvm.perf().on(getClass(), "Took " + tookMillis + "ms to find first open cycle " + scannedCycle);
            }
        } catch (RuntimeException ex) {
            // Perhaps initialization code needs to be moved away from constructor
            close();

            throw ex;
        }

        // always put references to "this" last.
        queue.addCloseListener(this);
    }

    /**
     * Checks if the current cycle has an end-of-file (EOF) marker.
     *
     * @return true if the cycle has an EOF marker, false otherwise
     */
    private boolean cycleHasEOF() {
        if (wire != null) {
            assert this.queue.writeLock().locked();
            assert this.store != null;

            if (wire.bytes().tryReserve(this)) {
                try {
                    return WireOut.EndOfWire.PRESENT ==
                            wire.endOfWire(false, timeoutMS(), TimeUnit.MILLISECONDS, store.writePosition());
                } finally {
                    wire.bytes().release(this);
                }
            }
        }

        return false;
    }

    private void releaseExactIndexPreflightBytes() {
        if (exactIndexPreflightBytes != null) {
            exactIndexPreflightBytes.releaseLast();
            exactIndexPreflightBytes = null;
        }
    }

    /**
     * Releases the resources associated with the given wire, if any.
     *
     * @param w the wire whose resources are to be released
     */
    private static void releaseBytesFor(Wire w) {
        if (w != null) {
            w.bytes().release(INIT);
        }
    }

    /**
     * Checks the append lock to determine if appending is allowed. This version
     * assumes that the process holding the lock is not the current process.
     */
    void checkAppendLock() {
        checkAppendLock(false);
    }

    /**
     * Checks the append lock, with an option to allow the current process to bypass the lock.
     *
     * @param allowMyProcess this will only be true for any writes coming from the sink replicator
     */
    private void checkAppendLock(boolean allowMyProcess) {
        if (appendLock.locked() && !appendLock.forceUnlockIfProcessIsDead())
            checkAppendLockLocked(allowMyProcess);
    }

    /**
     * Verifies if the append lock is held by another process and throws an exception if appending is not allowed.
     * This method is called when the lock is held.
     *
     * @param allowMyProcess If true, the current process is allowed to append even if the lock is held.
     */
    private void checkAppendLockLocked(boolean allowMyProcess) {
        // separate method as this is in fast path
        if (appendLock instanceof AbstractTSQueueLock) {
            final AbstractTSQueueLock appendLock = (AbstractTSQueueLock) this.appendLock;
            final long lockedBy = appendLock.lockedBy();
            if (lockedBy == AbstractTSQueueLock.UNLOCKED)
                return;
            boolean myPID = lockedBy == Jvm.getProcessId();
            if (allowMyProcess && myPID)
                return;
            throw new IllegalStateException("locked: unable to append because a lock is being held by pid=" + (myPID ? "me" : lockedBy) + ", file=" + queue.file());
        } else {
            throw new IllegalStateException("locked: unable to append, file=" + queue.file());
        }
    }

    /**
     * Writes a marshallable object to the excerpt.
     *
     * @param marshallable The object to write into the excerpt.
     */
    @Override
    public void writeBytes(@NotNull final WriteBytesMarshallable marshallable) {
        throwExceptionIfClosed();

        try (DocumentContext dc = writingDocument()) {
            Bytes<?> bytes = dc.wire().bytes();
            long wp = bytes.writePosition();
            boolean failed = true;
            try {
                marshallable.writeMarshallable(bytes);
                failed = false;
            } finally {
                // Roll back if the encoder failed or wrote no data
                if (failed || wp == bytes.writePosition())
                    dc.rollbackOnClose();
            }
        }
    }

    boolean isActiveForQueueClose(@Nullable final Thread excludeThread) {
        final Thread owner = activeDocumentOwner;
        if (owner != null && owner != excludeThread)
            return true;
        return teardownDeferred && !teardownFinished;
    }

    private boolean isActiveOnOtherThread(@NotNull final Thread current) {
        final Thread owner = activeDocumentOwner;
        return owner != null && owner != current;
    }

    private void beginWriteOperation(@NotNull final Thread current) {
        activeDocumentOwner = current;
        if (isClosing() || queue.isCloseInitiated()) {
            endWriteOperation();
            throw new ClosedIllegalStateException(getClass().getName() + " closed for " + current.getName(), closedHere);
        }
    }

    private void endWriteOperation() {
        if (activeDocumentOwner == null)
            return;
        activeDocumentOwner = null;
        if (closeState != 0 || teardownDeferred || queue.isCloseInitiated()) {
            onWriteOperationEndedDuringClose();
        }
    }

    private void onWriteOperationEndedDuringClose() {
        boolean finishNow = false;
        synchronized (closeDrainLock) {
            closeDrainLock.notifyAll();
            if (teardownDeferred && !teardownCompleted && activeDocumentOwner == null) {
                teardownCompleted = true;
                finishNow = true;
            }
        }
        if (finishNow) {
            finishPerformClose();
        }
        queue.onHandleOperationEnded();
    }

    /**
     * Handles the cleanup when the appender is closed, releasing resources and closing the store.
     */
    @Override
    protected void performClose() {
        boolean finishNow = false;
        final Thread current = Thread.currentThread();
        if (!isActiveOnOtherThread(current)) {
            synchronized (closeDrainLock) {
                if (!teardownCompleted) {
                    teardownCompleted = true;
                    finishNow = true;
                }
            }
        } else {
            final long waitTimeoutMs = Math.max(100L, queue.timeoutMS);
            final long deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitTimeoutMs);
            synchronized (closeDrainLock) {
                closeState = 1;
                try {
                    while (isActiveOnOtherThread(current)) {
                        final long remainingNs = deadlineNs - System.nanoTime();
                        if (remainingNs <= 0L) {
                            Jvm.warn().on(getClass(), "Timed out after " + waitTimeoutMs
                                    + " ms waiting for active write document on appender to complete before close; deferring teardown");
                            teardownDeferred = true;
                            break;
                        }
                        final long waitMs = remainingNs / 1_000_000L;
                        final int waitNs = (int) (remainingNs % 1_000_000L);
                        try {
                            closeDrainLock.wait(waitMs, waitNs);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            Jvm.warn().on(getClass(), "Interrupted while waiting for active write document on appender to complete before close; deferring teardown");
                            teardownDeferred = true;
                            break;
                        }
                    }
                    if (!teardownCompleted && !isActiveOnOtherThread(current)) {
                        teardownCompleted = true;
                        finishNow = true;
                    }
                } finally {
                    closeState = 0;
                }
            }
        }
        if (finishNow) {
            finishPerformClose();
        }
    }

    private void finishPerformClose() {
        try {
            //! The exact-append allocation regression's reference checks require this private view to close too.
            releaseExactIndexPreflightBytes();
            releaseBytesFor(wireForIndex);
            releaseBytesFor(wire);
            releaseBytesFor(bufferWire);

            if (pretoucher != null)
                pretoucher.close();

            if (store != null) {
                storePool.closeStore(store);
                store = null;
            }

            storePool.close();

            pretoucher = null;
            wireForIndex = null;
            wire = null;
            bufferWire = null;
        } finally {
            teardownFinished = true;
        }
    }

    @Override
    protected void assertCloseable() {
        queue.throwIfContextListenerCallbackActive();
        super.assertCloseable();
    }

    /**
     * pretouch() has to be run on the same thread, as the thread that created the appender. If you want to use pretouch() in another thread, you must
     * first create or have an appender that was created on this thread, and then use this appender to call the pretouch()
     */
    @Override
    public void pretouch() {
        throwExceptionIfClosed();
        queue.throwIfContextListenerCallbackActive();

        try {
            if (pretoucher == null)
                pretoucher = queue.createPretoucher();

            pretoucher.execute();

        } catch (Throwable e) {
            Jvm.warn().on(getClass(), e);
            throw Jvm.rethrow(e);
        }
    }

    /**
     * Executes a micro-touch, which may optimize small data access for this appender.
     *
     * @return true if the micro-touch operation is successful, false otherwise.
     */
    @Override
    public boolean microTouch() {
        throwExceptionIfClosed();

        if (microtoucher == null)
            microtoucher = new MicroToucher(this);

        return microtoucher.execute();
    }

    /**
     * Performs a background micro-touch operation on this appender.
     * Throws an exception if the appender is already closed.
     */
    @Override
    public void bgMicroTouch() {
        queue.throwIfContextListenerCallbackActive();
        if (isClosed())
            throw new ClosedIllegalStateException(getClass().getName() + " closed for " + Thread.currentThread().getName(), closedHere);

        if (microtoucher == null)
            microtoucher = new MicroToucher(this);

        microtoucher.bgExecute();
    }

    /**
     * @return the wire associated with this appender.
     */
    @Nullable
    @Override
    public Wire wire() {
        queue.throwIfContextListenerCallbackActive();
        if (activeDocumentOwner != Thread.currentThread())
            throwExceptionIfClosed();
        return wire;
    }

    /**
     * @return the wire used for indexing in this appender.
     */
    @Nullable
    @Override
    public Wire wireForIndex() {
        queue.throwIfContextListenerCallbackActive();
        if (activeDocumentOwner != Thread.currentThread())
            throwExceptionIfClosed();
        return wireForIndex;
    }

    @Nullable
    Wire wireForIndexInternal() {
        return wireForIndex;
    }

    /**
     * @return the timeout in milliseconds for operations in this appender.
     */
    @Override
    public long timeoutMS() {
        return queue.timeoutMS;
    }

    /**
     * Sets the last index written by this appender.
     *
     * @param index The last index to be set.
     */
    void lastIndex(long index) {
        this.lastIndex = index;
    }

    /**
     * @return true if the appender should record history, false otherwise.
     */
    @Override
    public boolean recordHistory() {
        return sourceId() != 0;
    }

    /**
     * Sets the cycle for this appender.
     *
     * @param cycle The cycle to be set.
     */
    void setCycle(int cycle) {
        if (cycle != this.cycle)
            setCycle2(cycle, WireStoreSupplier.CreateStrategy.CREATE);
    }

    /**
     * Sets the cycle for this appender, managing the wire and store transitions if needed.
     * It acquires a new store for the specified cycle and resets the wire positions accordingly.
     *
     * @param cycle          The cycle to set for the appender.
     * @param createStrategy The strategy used to create a new store.
     */
    private void setCycle2(final int cycle, final WireStoreSupplier.CreateStrategy createStrategy) {
        setCycle2(cycle, createStrategy, true);
    }

    private void setCycle2StrictExisting(final int cycle) {
        queue.evictCachedCycleMapping(cycle);
        setCycle2(cycle, WireStoreSupplier.CreateStrategy.REINITIALIZE_EXISTING, false);
    }

    private void setCycle2(final int cycle,
                           final WireStoreSupplier.CreateStrategy createStrategy,
                           final boolean reuseCurrentStore) {
        queue.throwExceptionIfClosed();
        if (cycle < 0)
            throw new IllegalArgumentException("You can not have a cycle that starts " +
                    "before Epoch. cycle=" + cycle);

        SingleChronicleQueue queue = this.queue;

        SingleChronicleQueueStore oldStore = this.store;

        SingleChronicleQueueStore newStore = storePool.acquire(
                cycle, createStrategy, reuseCurrentStore ? oldStore : null);
        if (!reuseCurrentStore && newStore == null)
            throw missingPhysicalCycle(cycle);

        // If the store has changed, update and close the old one
        if (newStore != oldStore) {
            this.store = newStore;
            if (oldStore != null)
                storePool.closeStore(oldStore);
        }
        resetWires(queue);

        // only set the cycle after the wire is set.
        this.cycle = cycle;

        if (this.store == null)
            return;

        wire.parent(this);
        wire.pauser(queue.pauserSupplier.get());
        if (recoverSealedRolls && createStrategy == WireStoreSupplier.CreateStrategy.READ_ONLY)
            resetPosition(store.lastPublishedSequenceNumber(wire));
        else
            resetPosition();
        // Rollback and micro-touch must use a position from this store, even if
        // its first encoder fails before publishing a document.
        lastPosition = store.writePosition();
        queue.onRoll(cycle);
    }

    /**
     * Releases the store (and its wires) that the construction-time EOF back-scan left this appender
     * parked on. The caller retains the discovered cycle as a forward floor for the next write.
     * Only the mapped-file reservation and open FD are dropped; nothing on disk changes.
     */
    private void releaseParkedStore() {
        releaseExactIndexPreflightBytes();
        if (store == null)
            return;

        releaseBytesFor(wireForIndex);
        releaseBytesFor(wire);
        wireForIndex = null;
        wire = null;

        storePool.closeStore(store);
        store = null;
        cycle = Integer.MIN_VALUE;
    }

    /**
     * Resets the wires (primary and indexing) for this appender based on the store.
     * Releases any existing wire resources before creating new ones.
     *
     * @param queue The ChronicleQueue instance to reset wires for.
     */
    private void resetWires(@NotNull final ChronicleQueue queue) {
        releaseExactIndexPreflightBytes();
        WireType wireType = queue.wireType();
        {
            Wire oldw = this.wire;
            this.wire = store == null ? null : createWire(wireType);
            assert wire != oldw || wire == null;
            releaseBytesFor(oldw);
        }
        {
            Wire old = this.wireForIndex;
            this.wireForIndex = store == null ? null : createWire(wireType);
            assert wireForIndex != old || wireForIndex == null;
            releaseBytesFor(old);
        }
    }

    /**
     * Creates a new wire for the appender based on the wire type and store bytes.
     * Sets the padding based on the data version.
     *
     * @param wireType The wire type used to create the wire.
     * @return The created Wire object.
     */
    private Wire createWire(@NotNull final WireType wireType) {
        final Wire w = wireType.apply(store.bytes());
        w.usePadding(store.dataVersion() > 0);
        return w;
    }

    /**
     * Resets the position of the wire to the last write position and updates the header number.
     * Verifies that the position and header number are valid and consistent.
     *
     * @return true if the header number changed, otherwise false.
     * @throws UnrecoverableTimeoutException If a timeout occurs during the operation.
     */
    private boolean resetPosition() {
        if (store == null || wire == null)
            return false;
        try {
            final boolean changed = resetPosition(store.lastSequenceNumber(this));
            assert !QueueSystemProperties.CHECK_INDEX || checkWritePositionHeaderNumber();
            return changed;
        } catch (StreamCorruptedException e) {
            throw new AssertionError(e);
        }
    }

    private boolean resetPosition(long lastSequenceNumber) {
        long originalHeaderNumber = wire.headerNumber();
        long INVALID_HEADER_NUMBER = -1;

        try {
            if (store == null || wire == null)
                return false;
            long position = store.writePosition();
            position(position, position);

            Bytes<?> bytes = wire.bytes();
            assert !QueueSystemProperties.CHECK_INDEX || checkPositionOfHeader(bytes);

            wire.headerNumber(queue.rollCycle().toIndex(cycle, lastSequenceNumber + 1) - 1);

            assert !QueueSystemProperties.CHECK_INDEX || wire.headerNumber() != INVALID_HEADER_NUMBER ||
                    checkIndex(wire.headerNumber(), positionOfHeader);

            bytes.writeLimit(bytes.capacity());
            return originalHeaderNumber != wire.headerNumber();

        } catch (@NotNull BufferOverflowException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * Checks the validity of the header position in the wire's bytes.
     *
     * @param bytes The Bytes object representing the wire's data.
     * @return true if the header position is valid, otherwise false.
     */
    private boolean checkPositionOfHeader(final Bytes<?> bytes) {
        if (positionOfHeader == 0) {
            return true;
        }
        int header = bytes.readVolatileInt(positionOfHeader);
        // ready or an incomplete message header?
        return isReadyData(header) || isReadyMetaData(header) || isNotComplete(header);
    }

    @NotNull
    @Override
    public <T> ExcerptAppender contextListener(@NotNull Class<T> writerType,
                                                @NotNull MarshallableOut.ContextListener<? super T> listener) {
        throwExceptionIfClosed();
        queue.throwIfContextListenerCallbackActive();
        queue.validateContextListenerCompatibility();
        if (contextListenerState.started())
            throw new IllegalStateException("Cannot change contextListener after this appender has written");
        contextListenerState = ContextListenerState.forAppender(this, context, writerType, listener);
        return this;
    }

    @Override
    public int contextCount() {
        if (queue.doubleBuffer)
            throw new IndexNotAvailableException("Context count is unavailable when double buffering because "
                    + "the target cycle is selected when the buffer is flushed");
        return isClosed() ? -1 : lastOrdinaryContextCount;
    }

    @NotNull
    @Override
    // throws UnrecoverableTimeoutException
    public DocumentContext writingDocument() {
        return writingDocument(false); // avoid overhead of a default method.
    }

    /**
     * Prepares and returns the write context for writing a document.
     *
     * @param metaData Whether the document contains metadata.
     * @return The prepared DocumentContext for writing.
     * @throws UnrecoverableTimeoutException If a timeout occurs while preparing the context.
     */
    @NotNull
    @Override
    // throws UnrecoverableTimeoutException
    public DocumentContext writingDocument(final boolean metaData) {
        final Thread current = Thread.currentThread();
        final boolean nestedByActiveOwner = count > 0 && activeDocumentOwner == current;
        if (!nestedByActiveOwner) {
            throwExceptionIfClosed();
            if (isClosing() || queue.isCloseInitiated()) {
                throw new ClosedIllegalStateException(getClass().getName() + " closing for " + current.getName(), closedHere);
            }
        }
        queue.throwIfContextListenerCallbackActive();
        // we allow the sink process to write metaData
        checkAppendLock(metaData);
        final boolean outer = !nestedByActiveOwner && count == 0;
        if (outer) {
            beginWriteOperation(current);
        }
        count++;
        boolean failed = true;
        try {
            DocumentContext writeContext = prepareAndReturnWriteContext(metaData);
            failed = false;
            return writeContext;
        } finally {
            if (failed) {
                count--;
                if (outer) {
                    endWriteOperation();
                }
            }
        }
    }

    private ContextListenerState acceptContextListenerWriteAttempt(
            boolean metaData, ContextListenerState state) {
        // Metadata and exact-index recovery are listener-free and do not consume the ordinary
        // output registration window.
        if (metaData)
            return state;
        if (state == ContextListenerState.UNSET)
            contextListenerState = state = ContextListenerState.NONE;
        state.onWriteAttempt();
        return state;
    }

    /**
     * Prepares and returns the {@link StoreAppenderContext} for writing data. This method checks if
     * the context needs to be reopened, locks the writeLock, handles double buffering if enabled,
     * and ensures the wire and cycle are set correctly for appending.
     *
     * @param metaData indicates if the write context is for metadata
     * @return the prepared {@link StoreAppenderContext} ready for writing
     */
    private StoreAppender.StoreAppenderContext prepareAndReturnWriteContext(boolean metaData) {
        ContextListenerState listenerState = contextListenerState;
        if (count > 1) {
            assert metaData == context.metaData;
            acceptContextListenerWriteAttempt(metaData, listenerState);
            return context;
        }

        boolean shouldPrepareDoubleBuffer = queue.doubleBuffer && writeLock.locked() && !metaData;

        if (shouldPrepareDoubleBuffer) {
            prepareDoubleBuffer();
            acceptContextListenerWriteAttempt(metaData, listenerState);
        } else {
            writeLock.lock();

            boolean failed = true;
            try {
                final long safeLength = queue.overlapSize();
                if (listenerState.requiresDestinationPreflight(metaData)) {
                    resolveOrdinaryAppendDestination();
                    acceptContextListenerWriteAttempt(false, listenerState);
                    if (listenerState.beforeDocument(false, lastOrdinaryContextCount))
                        resetPosition();
                    assert !QueueSystemProperties.CHECK_INDEX || checkWritePositionHeaderNumber();
                    openContext(metaData, safeLength, false, true);
                } else {
                    moveToCycleForAppend();
                    resetPosition();
                    assert !QueueSystemProperties.CHECK_INDEX || checkWritePositionHeaderNumber();
                    openContext(metaData, safeLength, true, true);
                    if (!metaData) {
                        acceptContextListenerWriteAttempt(false, listenerState);
                        lastOrdinaryContextCount = cycle;
                    }
                }

                // Move readPosition to the start of the context. i.e. readRemaining() == 0
                wire.bytes().readPosition(wire.bytes().writePosition());
                failed = false;
            } finally {
                if (failed)
                    writeLock.unlock();
            }
        }

        return context;
    }

    /**
     * Prepares the buffer for double buffering during writes. This involves allocating an elastic
     * buffer and associating it with the current wire type for temporary writing.
     */
    private void prepareDoubleBuffer() {
        context.isClosed = false;
        context.rollbackOnClose = false;
        context.buffered = true;
        if (bufferWire == null) {
            Bytes<?> bufferBytes = Bytes.allocateElasticOnHeap();
            bufferWire = queue().wireType().apply(bufferBytes);
        }
        context.wire = bufferWire;
        context.metaData(false);
    }

    /**
     * Acquires a document for writing, ensuring the context is prepared. If a document is already open
     * in the context, it reuses the same context unless it's a new chain element.
     *
     * @param metaData indicates if the document is for metadata
     * @return the current {@link DocumentContext} for writing
     */
    @Override
    public DocumentContext acquireWritingDocument(boolean metaData) {
        queue.throwIfContextListenerCallbackActive();
        if (!DISABLE_SINGLE_THREADED_CHECK)
            this.threadSafetyCheck(true);
        if (context.wire != null && context.isOpen() && context.chainedElement()) {
            throwExceptionIfClosed();
            return context;
        }
        return writingDocument(metaData);
    }

    /**
     * Ensures that EOF markers are properly added to all cycles, normalizing older cycles to ensure they are complete.
     * This method locks the writeLock and calls the internal {@link #normaliseEOFs0(int)} method for each cycle.
     */
    public void normaliseEOFs() {
        normaliseEOFs(null);
    }

    void normaliseEOFs(@Nullable Runnable afterCycleEnumeration) {
        queue.throwIfContextListenerCallbackActive();
        throwExceptionIfClosed();
        long start = System.nanoTime();
        final WriteLock writeLock = queue.writeLock();
        writeLock.lock();
        try {
            // CQE retries failed backfills before completion. The shared cursor records the
            // earliest cycle touched by those attempts; completion seals every such historical
            // cycle without sealing the effective ordinary-write destination.
            final int lastPublishedCycle = queue.lastPublishedCycle();
            final int activeCycle = Math.max(queue.cycle(), lastPublishedCycle);
            final int normaliseTo = (int) Math.min((long) lastPublishedCycle + 1, activeCycle);
            normaliseEOFs0(normaliseTo, afterCycleEnumeration, true);
        } finally {
            writeLock.unlock();
            long tookMillis = (System.nanoTime() - start) / 1_000_000;
            if (tookMillis > WARN_SLOW_APPENDER_MS)
                Jvm.perf().on(getClass(), "Took " + tookMillis + "ms to normaliseEOFs");
        }
    }

    /**
     * Internal method to normalize EOFs for all cycles up to the specified cycle.
     * Adds EOF markers where necessary and ensures all earlier cycles are finalized.
     *
     * @param cycle the target cycle up to which EOF normalization should occur
     */
    private void normaliseEOFs0(int cycle) {
        normaliseEOFs0(cycle, null, false);
    }

    private void normaliseEOFs0(int cycle, @Nullable Runnable afterCycleEnumeration, boolean failOnForeignFile) {
        final int publishedFirst = queue.firstPublishedCycleWithoutRefresh();
        if (publishedFirst == UNSET_CYCLE)
            return;
        final LongValue normalisedEOFsTo = queue.tableStoreAcquireWithExclusiveLock(
                NORMALISED_EOFS_TO_TABLESTORE_KEY, publishedFirst);
        final long storedNormalisedEOFsTo = normalisedEOFsTo.getVolatileValue();
        if (storedNormalisedEOFsTo < 0 || storedNormalisedEOFsTo > Integer.MAX_VALUE)
            throw new IllegalStateException("Invalid EOF normalisation cycle " + storedNormalisedEOFsTo
                    + " for queue=" + queue.fileAbsolutePath());

        final ExistingCycles range = enumerateExistingCycles(failOnForeignFile);
        final int first = range.first;
        if (range.isEmpty())
            return;
        final NavigableSet<Long> existingCycles = range.cycles;
        final int eofCycle = Math.max(first, Math.toIntExact(storedNormalisedEOFsTo));
        if (afterCycleEnumeration != null)
            afterCycleEnumeration.run();
        if (Jvm.isDebugEnabled(StoreAppender.class)) {
            Jvm.debug().on(StoreAppender.class, "Normalising from cycle " + eofCycle);
        }

        final int activeCycle = Math.max(queue.cycle(), queue.lastPublishedCycle());
        final int normaliseTo = Math.min(activeCycle, cycle);
        for (long existingCycle : existingCycles) {
            if (existingCycle < eofCycle)
                continue;
            if (existingCycle >= normaliseTo)
                break;

            final int cycleToNormalise = Math.toIntExact(existingCycle);
            setCycle2StrictExisting(cycleToNormalise);
            assert queue.writeLock().locked();
            ensureEndOfData("Unable to normalise end-of-data: queue="
                    + queue.fileAbsolutePath() + ", cycle=" + cycleToNormalise);
        }
        // The directory enumeration proves that every skipped cycle is absent.
        normalisedEOFsTo.setMaxValue(normaliseTo);
    }

    private ExistingCycles enumerateExistingCycles(boolean failOnForeignFile) {
        RuntimeException initialFailure = null;
        ExistingCycles range = null;
        try {
            range = enumerateExistingCycles0(failOnForeignFile);
        } catch (RuntimeException failure) {
            initialFailure = failure;
        }
        if (range != null && range.hasBothBoundaries())
            return range;

        final boolean initiallyObservedPublishedBounds = range != null && !range.isEmpty();
        try {
            if (initialFailure == null)
                queue.refreshDirectoryListing();
            range = enumerateExistingCycles0(failOnForeignFile);
        } catch (RuntimeException refreshedFailure) {
            if (initialFailure != null)
                refreshedFailure.addSuppressed(initialFailure);
            throw new IllegalStateException("Cannot enumerate physical roll generations after refresh: queue="
                    + queue.fileAbsolutePath(), refreshedFailure);
        }
        requireConsistentRefreshedRange(initiallyObservedPublishedBounds, range,
                queue.fileAbsolutePath(), initialFailure);
        return range;
    }

    private ExistingCycles enumerateExistingCycles0(boolean failOnForeignFile) {
        final int first = queue.firstPublishedCycleWithoutRefresh();
        if (first == UNSET_CYCLE)
            return ExistingCycles.empty();
        final int last = queue.lastPublishedCycle();
        try {
            return new ExistingCycles(first, last, queue.listFreshPhysicalCycles(failOnForeignFile));
        } catch (DateTimeException incompatibleRollFilename) {
            throw new IllegalStateException("Cannot enumerate all roll cycles with the persisted roll format: queue="
                    + queue.fileAbsolutePath() + ", first=" + first + ", last=" + last,
                    incompatibleRollFilename);
        }
    }

    static void requireConsistentRefreshedRange(boolean initiallyObservedPublishedBounds,
                                                ExistingCycles range,
                                                String queuePath,
                                                RuntimeException initialFailure) {
        if (range.hasBothBoundaries()
                && !(initiallyObservedPublishedBounds && range.isEmpty()))
            return;
        final IllegalStateException failure = new IllegalStateException(
                "Directory bounds remained inconsistent after refresh: queue=" + queuePath
                        + ", first=" + range.first + ", last=" + range.last
                        + ", observedCycles=" + range.cycles);
        if (initialFailure != null)
            failure.addSuppressed(initialFailure);
        throw failure;
    }

    static final class ExistingCycles {
        private final int first;
        private final int last;
        private final NavigableSet<Long> cycles;

        ExistingCycles(int first, int last, NavigableSet<Long> cycles) {
            this.first = first;
            this.last = last;
            this.cycles = cycles;
        }

        private static ExistingCycles empty() {
            return new ExistingCycles(UNSET_CYCLE, UNSET_CYCLE, new TreeSet<>());
        }

        private boolean hasBothBoundaries() {
            return isEmpty()
                    || (!cycles.isEmpty() && cycles.first() == first && cycles.last() == last);
        }

        private boolean isEmpty() {
            return first == UNSET_CYCLE;
        }
    }

    private void recordBackfillNormalisation(final int recoveredCycle) {
        // Lower the shared cursor even when clock rollback makes this the active high-water cycle.
        // normaliseEOFs0() excludes that active roll; retaining the lower bound lets a later
        // completion seal it after a newer roll is published.
        queue.tableStoreAcquire(NORMALISED_EOFS_TO_TABLESTORE_KEY, recoveredCycle)
                .setMinValue(recoveredCycle);
    }

    /**
     * Ensures the wire is set for the specified cycle, normalizing EOFs as needed.
     * If no wire exists, it creates a new wire for the current cycle.
     *
     * @param cycle the cycle for which the wire should be set
     */
    private void setWireIfNull(final int cycle) {
        setWireIfNull(cycle, WireStoreSupplier.CreateStrategy.CREATE);
    }

    private void setWireIfNull(final int cycle, WireStoreSupplier.CreateStrategy createStrategy) {
        if (createStrategy == WireStoreSupplier.CreateStrategy.REINITIALIZE_EXISTING
                && !queue.cycleFileExists(cycle))
            throw missingPublishedCycle(cycle);
        normaliseEOFs0(cycle);

        setCycle2(cycle, createStrategy);
        if (store == null)
            throw missingPublishedCycle(cycle);
    }

    /**
     * Moves an ordinary append to the latest cycle known by either time, this appender, or another
     * writer. Time-provider rollback must not move an appender back into a historical roll.
     */
    private void moveToCycleForAppend() {
        final int publishedCycle = queue.lastPublishedCycle();
        final boolean hasPublishedCycle = publishedCycle != UNSET_CYCLE;
        // Another writer may have rolled to a later cycle while this appender was idle.
        final int targetCycle = hasPublishedCycle ? Math.max(queue.cycle(), publishedCycle) : queue.cycle();
        final boolean publishedCycleMustExist = hasPublishedCycle && targetCycle == publishedCycle;
        if (wire == null) {
            // We can repair an incomplete header, but recreating a missing roll would hide data loss.
            setWireIfNull(targetCycle, publishedCycleMustExist
                    ? WireStoreSupplier.CreateStrategy.REINITIALIZE_EXISTING
                    : WireStoreSupplier.CreateStrategy.CREATE);
            return;
        }

        // Staying in the same cycle needs no filesystem lookup.
        if (cycle < targetCycle) {
            if (publishedCycleMustExist)
                requirePublishedCycle(publishedCycle);
            rollCycleTo(targetCycle, false, publishedCycleMustExist);
        }
    }

    private void requirePublishedCycle(int publishedCycle) {
        // Check that the destination can be opened before sealing the current roll.
        final SingleChronicleQueueStore ignored = queue.pool.acquire(
                publishedCycle, WireStoreSupplier.CreateStrategy.REINITIALIZE_EXISTING, null);
        try {
            if (ignored == null)
                throw missingPublishedCycle(publishedCycle);
        } finally {
            // Closing through the pool also notifies the file listener that we released the store.
            if (ignored != null)
                queue.pool.closeStore(ignored);
        }
    }

    private IllegalStateException missingPublishedCycle(int publishedCycle) {
        return new IllegalStateException("Highest/current roll " + publishedCycle
                + " disappeared while Queue metadata remains");
    }

    private IllegalStateException missingPhysicalCycle(int missingCycle) {
        return new IllegalStateException("Roll generation disappeared while normalising EOF: queue="
                + queue.fileAbsolutePath() + ", cycle=" + missingCycle);
    }

    /**
     * Selects the authoritative ordinary-write destination without opening an application header.
     * QUEUE-144 invokes context listeners only after this method has fixed the actual cycle.
     */
    private void resolveOrdinaryAppendDestination() {
        moveToCycleForAppend();
        resetPosition();
        int header = nextApplicationHeader();
        if (header == END_OF_DATA) {
            advanceOrdinaryAppendCycle();
            resetPosition();
            header = nextApplicationHeader();
        }
        if (header == END_OF_DATA)
            throw new WriteAfterEOFException();
        lastOrdinaryContextCount = cycle;
    }

    private int nextApplicationHeader() {
        positionForNextHeader();
        return nextHeaderAt(wire.bytes().writePosition());
    }

    private int nextHeaderAt(long position) {
        final Bytes<?> bytes = wire.bytes();
        for (; ; ) {
            if (store.dataVersion() > 0)
                position += BytesUtil.padOffset(position);
            final int header = bytes.readVolatileInt(position);
            if (!isReadyMetaData(header))
                return header;
            position += SPB_HEADER_SIZE + lengthOf(header);
        }
    }

    /**
     * Writes a header for the current wire, ensuring the correct position and header number
     * is set for the next write operation.
     *
     * @param safeLength the safe length of data that can be written
     * @param metaData   whether the document is excluded from the sequence index
     * @param structured whether this document may use the remaining mapped chunk and overlap
     * @return the position of the written header
     */
    private long writeHeader(final long safeLength, final boolean metaData, final boolean structured) {
        positionForNextHeader();
        if (!metaData && nextHeaderAt(wire.bytes().writePosition()) != END_OF_DATA) {
            long nextSequence = wire.headerNumber() - queue.rollCycle().toIndex(cycle, 0) + 1;
            store.indexing.checkSequenceCapacity(nextSequence);
        }
        final Bytes<?> bytes = wire.bytes();
        final long outerLimit = bytes.writeLimit();
        boolean failed = true;
        try {
            long headerPosition = wire.enterHeader(safeLength);
            if (structured && bytes instanceof MappedBytes) {
                MappedFile mapping = ((MappedBytes) bytes).mappedFile();
                long chunkSize = mapping.chunkSize();
                long bodyRoom = chunkSize - headerPosition % chunkSize + mapping.overlapSize() - SPB_HEADER_SIZE;
                bytes.writeLimit(Math.min(outerLimit, bytes.writePosition() + Math.min(bodyRoom, LENGTH_MASK)));
            }
            failed = false;
            return headerPosition;
        } finally {
            if (failed)
                ((InternalWire) wire).forceNotInsideHeader();
        }
    }

    /**
     * Positions at the next physical header without opening it. Exact recovery must inspect that
     * header so it can reject EOF or an incomplete record before opening the slot.
     */
    private void positionForNextHeader() {
        Bytes<?> bytes = wire.bytes();
        // writePosition points at the last record in the queue, so we can just skip it and we're ready for write
        long lastPos = store.writePosition();
        if (positionOfHeader < lastPos || wire.headerNumber() == Long.MIN_VALUE) {
            // queue moved since we last touched it - recalculate header number

            try {
                wire.headerNumber(queue.rollCycle().toIndex(cycle, store.lastSequenceNumber(this) + 1) - 1);
            } catch (StreamCorruptedException ex) {
                Jvm.warn().on(getClass(), "Couldn't find last sequence", ex);
            }
        }
        final int header = bytes.readVolatileInt(lastPos);
        assert header != NOT_INITIALIZED;
        lastPos += lengthOf(header) + SPB_HEADER_SIZE;
        bytes.writePosition(lastPos);
    }

    /**
     * Positions the wire at an unused exact-index slot, skipping ready metadata without changing it.
     */
    private void prepareExactIndexRecovery(final long recoveryIndex) {
        assert writeLock.locked();

        final int recoveryCycle = queue.rollCycle().toCycle(recoveryIndex);
        final Bytes<?> bytes = wire.bytes();
        positionForNextHeader();
        long recoveryPosition = bytes.writePosition();
        for (; ; ) {
            // Exact-index recovery is rejected for legacy unpadded stores before this method.
            recoveryPosition += BytesUtil.padOffset(recoveryPosition);
            final int header = bytes.readVolatileInt(recoveryPosition);
            if (header == NOT_INITIALIZED) {
                recordBackfillNormalisation(recoveryCycle);
                bytes.writePosition(recoveryPosition);
                return;
            }
            // Recheck the physical word before handing the slot to Wire.
            rejectSealedOrIncompleteHeader(header, recoveryIndex);
            if (isReadyMetaData(header)) {
                recoveryPosition += SPB_HEADER_SIZE + lengthOf(header);
                continue;
            }
            if (isReadyData(header)) {
                // publishUnpublishedRecords() runs before this scan while the write lock is
                // held, so ready data beyond the published position indicates corruption.
                throw new IllegalStateException("Ready data record after the published write position at "
                        + recoveryPosition + " in " + queue.fileAbsolutePath());
            }
            throw new IllegalStateException("Unexpected recovery header 0x" + Integer.toHexString(header));
        }
    }

    private void rejectSealedOrIncompleteHeader(int header, long index) {
        if ((header & NOT_COMPLETE) != 0) {
            String boundary = header == END_OF_DATA ? "sealed roll" : "incomplete header";
            throw new ExactWriteBoundaryException("Exact-index write rejected at " + boundary
                    + ": queue=" + queue.fileAbsolutePath() + ", index=0x" + Long.toHexString(index));
        }
    }

    private void advanceOrdinaryAppendCycle() {
        // Check for overflow before creating a roll. The EOF already seals the current cycle.
        if (cycle == Integer.MAX_VALUE)
            throw new IllegalStateException("Cannot advance ordinary append beyond cycle " + cycle);
        rollCycleTo(cycle + 1, true);
    }

    /**
     * Opens an ordinary header. END_OF_DATA advances to cycle + 1 exactly once. A second EOF
     * indicates inconsistent state and is propagated. Exact-index writes do not use this path.
     */
    private long writeHeaderForOrdinaryAppend(final long safeLength, final boolean metaData, final boolean structured) {
        try {
            return writeHeader(safeLength, metaData, structured);
        } catch (WriteAfterEOFException ignored) {
            // Older Wire versions can leave the header open on EOF. Clear that state before rollover can fail.
            ((InternalWire) wire).forceNotInsideHeader();
            advanceOrdinaryAppendCycle();
            try {
                return writeHeader(safeLength, metaData, structured);
            } catch (WriteAfterEOFException secondEOF) {
                // Leave the appender reusable, but let the caller handle a second sealed cycle.
                ((InternalWire) wire).forceNotInsideHeader();
                throw secondEOF;
            }
        }
    }

    /**
     * Opens a new write context for appending data, setting up the necessary parameters such as
     * the header, write position, and metadata flag.
     *
     * @param metaData         indicates if the context is for metadata
     * @param safeLength       the maximum length of data that can be safely written
     * @param rollAtEndOfData  whether this ordinary append may advance once past a sealed roll;
     *                         exact-index writes pass {@code false} and remain strict
     * @param structured       whether this document may use the remaining mapped chunk and overlap
     */
    private void openContext(final boolean metaData, final long safeLength, final boolean rollAtEndOfData, final boolean structured) {
        assert wire != null;
        this.positionOfHeader = rollAtEndOfData
                ? writeHeaderForOrdinaryAppend(safeLength, metaData, structured)
                : writeHeader(safeLength, metaData, structured);
        context.isClosed = false;
        context.rollbackOnClose = false;
        context.buffered = false;
        context.wire = wire;
        context.metaData(metaData);
    }

    /**
     * Opens a document for a context listener while this appender's write lock is already held.
     *
     * <p>This is package-private solely for {@link ContextListenerState}. Context
     * listeners cannot use the regular appender entry points because those paths attempt to acquire
     * the non-reentrant write lock again.</p>
     *
     * @param metaData whether the listener document contains metadata
     */
    void openContextForContextListener(boolean metaData) {
        resetPosition();
        openContext(metaData, queue.overlapSize(), false, true);
    }

    /**
     * Closes the document written by a context listener without releasing the appender's write
     * lock, which remains owned by the outer application write.
     *
     * <p>The temporary count prevents any nesting state from the application write from suppressing
     * the listener document's commit. The original count is restored for the application document
     * that follows.</p>
     */
    void closeContextForContextListener() {
        int savedCount = count;
        try {
            count = 1;
            context.close(false, false);
        } finally {
            count = savedCount;
        }
    }

    /**
     * Checks if the current header number matches the expected sequence in the queue.
     * Throws an {@link AssertionError} if there is a mismatch.
     *
     * @return always {@code true} on normal completion, so this method can be used in an {@code assert} statement
     * @throws AssertionError if the header sequence does not match the sequence at the current header position
     */
    boolean checkWritePositionHeaderNumber() {
        if (wire == null || wire.headerNumber() == Long.MIN_VALUE) return true;

        try {
            long pos = positionOfHeader;
            if (pos == 0)
                return true;

            long seq1 = queue.rollCycle().toSequenceNumber(wire.headerNumber() + 1) - 1;
            long seq2 = store.sequenceForPosition(this, pos, true);

            if (seq1 != seq2) {
                String message = "~~~~~~~~~~~~~~ " +
                        "thread: " + Thread.currentThread().getName() +
                        " pos: " + pos +
                        " header: " + wire.headerNumber() +
                        " seq1: " + seq1 +
                        " seq2: " + seq2;
                throw new AssertionError(message);
            }
        } catch (Exception e) {
            // Log and rethrow unexpected failures while validating the header number.
            Jvm.warn().on(getClass(), e);
            throw Jvm.rethrow(e);
        }
        return true;
    }

    /**
     * Returns the source ID of this appender's queue.
     *
     * @return the source ID
     */
    @Override
    public int sourceId() {
        return queue.sourceId;
    }

    /**
     * Writes the provided {@link BytesStore} to the queue. Locks the queue before writing
     * and ensures the wire and cycle are correctly set for the operation.
     *
     * @param bytes the {@link BytesStore} containing the data to be written
     */
    @Override
    public void writeBytes(@NotNull final BytesStore<?, ?> bytes) {
        appendBytes(bytes, false);
    }

    private void appendBytes(@NotNull final BytesStore<?, ?> bytes, boolean structured) {
        throwExceptionIfClosed();
        if (isClosing() || queue.isCloseInitiated()) {
            throw new ClosedIllegalStateException(getClass().getName() + " closing for " + Thread.currentThread().getName(), closedHere);
        }
        queue.throwIfContextListenerCallbackActive();
        checkAppendLock();
        beginWriteOperation(Thread.currentThread());
        try {
            writeBytesWithLock(bytes, structured);
        } finally {
            endWriteOperation();
        }
    }

    private void writeBytesWithLock(@NotNull final BytesStore<?, ?> bytes, boolean structured) {
        ContextListenerState listenerState = contextListenerState;
        writeLock.lock();
        boolean prepared = false;
        boolean failed = true;
        long previousLimit = 0;
        try {
            if (listenerState.requiresDestinationPreflight(false)) {
                resolveOrdinaryAppendDestination();
                acceptContextListenerWriteAttempt(false, listenerState);
                if (listenerState.beforeRawDocument(lastOrdinaryContextCount))
                    resetPosition();
                previousLimit = wire.bytes().writeLimit();
                this.positionOfHeader = writeHeader(queue.overlapSize(), false, structured);
            } else {
                moveToCycleForAppend();
                previousLimit = wire.bytes().writeLimit();
                this.positionOfHeader = writeHeaderForOrdinaryAppend(queue.overlapSize(), false, structured);
                acceptContextListenerWriteAttempt(false, listenerState);
                lastOrdinaryContextCount = cycle;
            }
            prepared = true;
            assert isInsideHeader(wire);
            Bytes<?> wireBytes = wire.bytes();
            if (bytes.readRemaining() > wireBytes.writeRemaining())
                throw new BufferOverflowException();
            beforeAppend(wire, wire.headerNumber() + 1);
            wireBytes.write(bytes);
            wire.updateHeader(positionOfHeader, false, 0);
            failed = false;
            recordCommittedData(wire.headerNumber(), positionOfHeader);
        } catch (StreamCorruptedException e) {
            throw new AssertionError(e);
        } finally {
            try {
                if (prepared && failed)
                    rollbackUncommittedHeader(previousLimit);
            } finally {
                writeLock.unlock();
            }
        }
    }

    private void rollbackUncommittedHeader(final long previousLimit) {
        final Wire currentWire = this.wire;
        if (currentWire == null)
            return;
        final Bytes<?> wireBytes = currentWire.bytes();
        try {
            long end = wireBytes.writePosition();
            wireBytes.writeLimit(Math.max(wireBytes.writeLimit(), previousLimit));
            for (long i = positionOfHeader; i <= end; i++)
                wireBytes.writeByte(i, (byte) 0);
            long resetPos = store != null ? store.writePosition() : this.lastPosition;
            position0(resetPos, resetPos, wireBytes);
            wireBytes.writeLimit(previousLimit);
        } catch (BufferOverflowException | IllegalStateException e) {
            if ((wireBytes instanceof MappedBytes && ((MappedBytes) wireBytes).isClosed())
                    || (store != null && store.isClosed()))
                Jvm.warn().on(getClass(), "Unable to roll back excerpt as it is closed.");
            else
                throw e;
        } finally {
            ((InternalWire) currentWire).forceNotInsideHeader();
        }
    }

    /**
     * Checks if the current wire is inside a valid header. For certain wire types, this method
     * will validate if the current position is within a header.
     *
     * @param wire the {@link Wire} to check
     * @return true if inside a valid header, false otherwise
     */
    private boolean isInsideHeader(Wire wire) {
        return (wire instanceof AbstractWire) ? ((AbstractWire) wire).isInsideHeader() : true;
    }

    /**
     * Writes the provided {@link BytesStore} to the queue at the specified index.
     * Acquires a write lock before performing the operation.
     *
     * @param index the index to write at
     * @param bytes the data to be written
     */
    @Override
    public void writeBytes(final long index, @NotNull final BytesStore<?, ?> bytes) {
        writeAtIndex(index, bytes, false);
    }

    @Override
    public void writeBytesStrict(final long index, @NotNull final BytesStore<?, ?> bytes) {
        writeAtIndex(index, bytes, true);
    }

    private void writeAtIndex(long index, BytesStore<?, ?> bytes, boolean strict) {
        throwExceptionIfClosed();
        if (isClosing() || queue.isCloseInitiated()) {
            throw new ClosedIllegalStateException(getClass().getName() + " closing for " + Thread.currentThread().getName(), closedHere);
        }
        queue.throwIfContextListenerCallbackActive();
        checkAppendLock();
        beginWriteOperation(Thread.currentThread());
        try {
            writeLock.lock();
            try {
                if (strict)
                    writeBytesInternalStrict(index, bytes);
                else
                    writeBytesInternal(index, bytes);
            } finally {
                writeLock.unlock();
            }
        } finally {
            endWriteOperation();
        }
    }

    /** Used by replication when the caller already holds the write lock. */
    protected void writeBytesInternalStrict(long index, @NotNull BytesStore<?, ?> bytes) {
        writeAtIndexLocked(index, bytes, true);
    }

    @Override
    public RecentRollBackfill recentRollBackfill() {
        throwExceptionIfClosed();
        if (!recoverSealedRolls || !RecentRollBackfill.isEnabled())
            throw new IllegalStateException("Recent roll backfill requires " + RecentRollBackfill.PROPERTY);
        return new RecentRollBackfill(queue, this);
    }

    void ensureEndOfData(final String failureMessage) {
        if (store.writeEOF(wire, timeoutMS()) || cycleHasEOF())
            return;
        throw new IllegalStateException(failureMessage);
    }

    /**
     * Appends bytes without write lock. Should only be used if write lock is acquired externally. Never use without write locking as it WILL corrupt
     * the queue file and cause data loss.
     *
     * @param index Index to append at
     * @param bytes The excerpt bytes
     * @throws IndexOutOfBoundsException when the index specified is not after the end of the queue
     */
    protected void writeBytesInternal(final long index, @NotNull final BytesStore<?, ?> bytes) {
        writeAtIndexLocked(index, bytes, false);
    }

    private void writeAtIndexLocked(long index, BytesStore<?, ?> bytes, boolean strict) {
        checkAppendLock(true);

        final RollCycle rollCycle = queue.rollCycle();
        final int cycle = rollCycle.toCycle(index);
        final long sequenceNumber = rollCycle.toSequenceNumber(index);
        if (sequenceNumber >= rollCycle.maxMessagesPerCycle())
            throw new IllegalArgumentException("Exact-index sequence " + sequenceNumber
                    + " is outside maxMessagesPerCycle=" + rollCycle.maxMessagesPerCycle()
                    + " for index=0x" + Long.toHexString(index));

        // Strict retries always check the physical record, even when replay is enabled.
        ExactIndexState exactIndexState = !strict && recoverSealedRolls && canWriteNextOpenIndex(cycle, index)
                ? new ExactIndexState(true, lastExactPosition, sequenceNumber - 1, sequenceNumber - 1, NOT_INITIALIZED)
                : exactIndexStateWithoutMutation(cycle, sequenceNumber, bytes, strict);
        if (!exactIndexState.targetExists && queue.cycleFileExists(cycle)) {
            if (sequenceNumber != 0)
                throw new IllegalIndexException(index, rollCycle.toIndex(cycle, 0) - 1);
            try (SingleChronicleQueueStore recovered = storePool.acquire(
                    cycle, WireStoreSupplier.CreateStrategy.REINITIALIZE_EXISTING, null)) {
                if (recovered == null)
                    throw missingPublishedCycle(cycle);
            }
            exactIndexState = exactIndexStateWithoutMutation(cycle, sequenceNumber, bytes, strict);
        }
        if (!exactIndexState.targetExists)
            requireAbsentExactTargetCanBeCreated(cycle);
        if (exactIndexState.hasPublishedIndex()
                && index <= exactIndexState.publishedIndex(rollCycle, cycle))
            return;

        final long nextIndexInTarget = exactIndexState.nextPhysicalIndex(rollCycle, cycle);
        rejectSealedOrIncompleteHeader(exactIndexState.terminalHeader, index);
        if (index > nextIndexInTarget)
            throw new IllegalIndexException(index, nextIndexInTarget - 1);

        if (wire == null)
            setWireIfNull(cycle);

        // If the header number has changed, the appender has rolled.
        if (this.cycle != cycle)
            rollCycleTo(cycle, this.cycle > cycle);

        requirePaddedExactStore(store, cycle);

        resetPosition(exactIndexState.lastPublishedSequence);
        // A crash can leave complete records beyond the published write position.
        final long adoptedIndex = publishUnpublishedRecords(cycle, index, exactIndexState);
        if (index == adoptedIndex)
            return;

        long headerNumber = wire.headerNumber();
        boolean isNextIndex = headerNumber < Long.MAX_VALUE && index == headerNumber + 1;
        if (!isNextIndex) {
            if (index > headerNumber)
                throw new IllegalIndexException(index, headerNumber);
            comparePublishedEntry(store, wire, cycle, sequenceNumber, bytes, strict);
            return;
        }

        prepareExactIndexRecovery(index);

        writeBytesInternal(bytes, false, false);
        if (recoverSealedRolls) {
            if (lastExactStore != store) {
                lastExactStore = store;
                lastExactFileKey = fileKey(store.file());
            }
            lastExactIndex = index;
            lastExactPosition = store.writePosition();
        }
        //assert !QueueSystemProperties.CHECK_INDEX || checkWritePositionHeaderNumber();

        headerNumber = wire.headerNumber();
        boolean isIndex = index == headerNumber;
        if (!isIndex) {
            throw new IllegalStateException("index: " + index + ", header: " + headerNumber);
        }

    }

    /**
     * Publishes ready data left beyond the store write position when a writer stopped between
     * making a header ready and {@link #recordCommittedData(long, long)}. Publication stops at the
     * requested ready record, or at the final predecessor of an exact-next request, so replaying an
     * older index cannot publish unrelated later data.
     */
    private long publishUnpublishedRecords(final int cycle,
                                           final long requestedIndex,
                                           final ExactIndexState exactIndexState) {
        final RollCycle rollCycle = queue.rollCycle();
        final long requestedSequence = rollCycle.toSequenceNumber(requestedIndex);
        final long sequenceToPublish = Math.min(requestedSequence, exactIndexState.lastPhysicalSequence);
        if (sequenceToPublish <= exactIndexState.lastPublishedSequence)
            return Long.MIN_VALUE;

        final Bytes<?> bytes = wire.bytes();
        final long publishedPosition = store.writePosition();
        if (publishedPosition != exactIndexState.publishedPosition)
            throw new IllegalStateException("Exact-index target changed after preflight: queue="
                    + queue.fileAbsolutePath() + ", cycle=" + cycle);
        long position = publishedPosition
                + lengthOf(bytes.readVolatileInt(publishedPosition)) + SPB_HEADER_SIZE;
        long lastReadyDataPosition = -1;
        long readySequence = exactIndexState.lastPublishedSequence;
        for (; ; ) {
            position += BytesUtil.padOffset(position);
            final int header = bytes.readVolatileInt(position);
            if (isReadyData(header)) {
                lastReadyDataPosition = position;
                if (++readySequence == sequenceToPublish)
                    break;
            } else if (!isReadyMetaData(header)) {
                break;
            }
            position += SPB_HEADER_SIZE + lengthOf(header);
        }
        if (lastReadyDataPosition < 0 || readySequence != sequenceToPublish)
            throw new IllegalStateException("Exact-index physical state changed after preflight: queue="
                    + queue.fileAbsolutePath() + ", cycle=" + cycle);

        final long lastIndex = rollCycle.toIndex(cycle, readySequence);
        try {
            recordBackfillNormalisation(cycle);
            wire.headerNumber(lastIndex);
            recordCommittedData(lastIndex, lastReadyDataPosition);
            return lastIndex;
        } catch (StreamCorruptedException e) {
            throw new AssertionError(e);
        }
    }

    private boolean canWriteNextOpenIndex(int cycle, long index) {
        if (store == null || store != lastExactStore || this.cycle != cycle || index != lastExactIndex + 1
                || wire.headerNumber() != lastExactIndex || store.writePosition() != lastExactPosition || lastExactFileKey == null)
            return false;
        Object currentKey = fileKey(store.file());
        if (currentKey == null)
            return false;
        if (!lastExactFileKey.equals(currentKey))
            throw new IllegalStateException("Exact write lost its roll generation: " + store.file());
        Bytes<?> view = wire.bytes();
        int previousHeader = view.readVolatileInt(lastExactPosition);
        if (!isReadyData(previousHeader))
            return false;
        long end = lastExactPosition + SPB_HEADER_SIZE + lengthOf(previousHeader);
        end += BytesUtil.padOffset(end);
        return view.readVolatileInt(end) == NOT_INITIALIZED;
    }

    private static Object fileKey(File file) {
        try {
            return Files.readAttributes(file.toPath(), BasicFileAttributes.class).fileKey();
        } catch (IOException e) {
            return null;
        }
    }

    /**
     * Reads the publication boundary, contiguous physical records and terminal header through a
     * private read-only view, so every duplicate or gap can be classified before this appender
     * rolls, seals or publishes anything.
     */
    private ExactIndexState exactIndexStateWithoutMutation(final int cycle,
                                                           final long requestedSequence,
                                                           @NotNull final BytesStore<?, ?> suppliedBytes, boolean strict) {
        final RollCycle rollCycle = queue.rollCycle();
        final SingleChronicleQueueStore target = store != null && store.cycle() == cycle && !store.isClosed()
                ? store : queue.storeForCycle(cycle, queue.epoch(), false, null);
        final boolean borrowed = target == store;
        try {
            if (target == null)
                return ExactIndexState.absent();
            requirePaddedExactStore(target, cycle);
            if (borrowed && exactIndexPreflightBytes == null)
                exactIndexPreflightBytes = target.bytes();
            final MappedBytes bytes = borrowed ? exactIndexPreflightBytes : target.bytes();
            try {
                bytes.clear();
                final long publishedPosition = target.writePosition();
                final Wire preflightWire = queue.wireType().apply(bytes);
                preflightWire.usePadding(target.dataVersion() > 0);
                final long lastPublishedSequence = target.lastPublishedSequenceNumber(preflightWire);
                if (lastPublishedSequence < -1
                        || lastPublishedSequence >= rollCycle.maxMessagesPerCycle())
                    throw new IllegalStateException("Invalid published sequence " + lastPublishedSequence
                            + " in cycle " + cycle + " for queue=" + queue.fileAbsolutePath());

                if (requestedSequence <= lastPublishedSequence) {
                    comparePublishedEntry(target, preflightWire, cycle, requestedSequence, suppliedBytes, strict);
                    return new ExactIndexState(true, publishedPosition, lastPublishedSequence,
                            lastPublishedSequence, NOT_INITIALIZED);
                }

                long lastPhysicalSequence = lastPublishedSequence;
                long requestedReadyPosition = -1;
                long position = publishedPosition
                        + lengthOf(bytes.readVolatileInt(publishedPosition)) + SPB_HEADER_SIZE;
                for (; ; ) {
                    position += BytesUtil.padOffset(position);
                    final int header = bytes.readVolatileInt(position);
                    if (isReadyData(header)) {
                        if (++lastPhysicalSequence >= rollCycle.maxMessagesPerCycle())
                            throw new IllegalStateException("Physical sequence exceeds maxMessagesPerCycle in cycle "
                                    + cycle + " for queue=" + queue.fileAbsolutePath());
                        if (lastPhysicalSequence == requestedSequence)
                            requestedReadyPosition = position;
                    } else if (!isReadyMetaData(header)) {
                        if (requestedReadyPosition >= 0) {
                            bytes.readLimit(requestedReadyPosition + SPB_HEADER_SIZE
                                    + lengthOf(bytes.readVolatileInt(requestedReadyPosition)));
                            bytes.readPosition(requestedReadyPosition);
                            compareExistingEntry(cycle, requestedSequence, bytes, suppliedBytes, "ready", strict);
                        }
                        return new ExactIndexState(true, publishedPosition, lastPublishedSequence,
                                lastPhysicalSequence, header);
                    }
                    position += SPB_HEADER_SIZE + lengthOf(header);
                }
            } finally {
                if (!borrowed)
                    bytes.releaseLast();
            }
        } finally {
            if (!borrowed && target != null)
                target.close();
        }
    }

    private void comparePublishedEntry(@NotNull final SingleChronicleQueueStore target,
                                       @NotNull final Wire comparisonWire,
                                       final int cycle,
                                       final long sequenceNumber,
                                       @NotNull final BytesStore<?, ?> suppliedBytes, boolean strict) {
        final Bytes<?> existingBytes = comparisonWire.bytes();
        final long savedReadPosition = existingBytes.readPosition();
        final long savedReadLimit = existingBytes.readLimit();
        try {
            final ExcerptContext comparisonContext = new WireExcerptContext(comparisonWire, timeoutMS());
            final ScanResult scanResult = target.moveToIndexForRead(comparisonContext, sequenceNumber);
            if (scanResult != ScanResult.FOUND) {
                if (strict)
                    throw new DivergentQueueIndexException(queue.fileAbsolutePath(), queue.rollCycle().toIndex(cycle, sequenceNumber),
                            -1, suppliedBytes.readRemaining(), "unverifiable(" + scanResult + ")");
                warnUnableToComparePublishedEntry(cycle, sequenceNumber, suppliedBytes, scanResult);
                return;
            }
            compareExistingEntry(cycle, sequenceNumber, existingBytes, suppliedBytes, "published", strict);

        } finally {
            existingBytes.readPositionRemaining(savedReadPosition, savedReadLimit - savedReadPosition);
        }
    }

    private void compareExistingEntry(final int cycle,
                                      final long sequenceNumber,
                                      @NotNull final Bytes<?> existingBytes,
                                      @NotNull final BytesStore<?, ?> suppliedBytes,
                                      final String recordState, boolean strict) {
        final int header = existingBytes.readVolatileInt();
        if (strict && !isReadyData(header))
            throw new DivergentQueueIndexException(queue.fileAbsolutePath(), queue.rollCycle().toIndex(cycle, sequenceNumber),
                    -1, suppliedBytes.readRemaining(), "unverifiable");
        assert isReadyData(header);
        final int existingLength = lengthOf(header);
        final long suppliedLength = suppliedBytes.readRemaining();
        final long index = queue.rollCycle().toIndex(cycle, sequenceNumber);
        if (existingLength == suppliedLength
                && existingBytes.equalBytes(suppliedBytes, existingLength)) {
            if (Jvm.isDebugEnabled(getClass()))
                Jvm.debug().on(getClass(), "Exact-index duplicate matches " + recordState + " content and was ignored: queue="
                        + queue.fileAbsolutePath() + ", cycle=" + cycle + ", index=0x" + Long.toHexString(index)
                        + ", length=" + existingLength);
            return;
        }

        if (strict)
            throw new DivergentQueueIndexException(queue.fileAbsolutePath(), index, existingLength, suppliedLength, recordState);

        Jvm.warn().on(getClass(), "Exact-index duplicate differs from " + recordState + " content and was ignored: queue="
                + queue.fileAbsolutePath() + ", cycle=" + cycle + ", index=0x" + Long.toHexString(index)
                + ", existingLength=" + existingLength + ", suppliedLength=" + suppliedLength
                + (existingLength == suppliedLength ? " (same length, different bytes)" : " (length mismatch)"));
    }

    private void warnUnableToComparePublishedEntry(final int cycle,
                                                   final long sequenceNumber,
                                                   @NotNull final BytesStore<?, ?> suppliedBytes,
                                                   @NotNull final ScanResult reason) {
        final long index = queue.rollCycle().toIndex(cycle, sequenceNumber);
        Jvm.warn().on(getClass(), "Exact-index duplicate could not be compared and was ignored: queue="
                + queue.fileAbsolutePath() + ", cycle=" + cycle + ", index=0x" + Long.toHexString(index)
                + ", suppliedLength=" + suppliedBytes.readRemaining() + ", reason=" + reason);
    }

    static final class WireExcerptContext implements ExcerptContext {
        @NotNull
        private final Wire wire;
        private final long timeoutMS;

        WireExcerptContext(@NotNull final Wire wire, final long timeoutMS) {
            this.wire = wire;
            this.timeoutMS = timeoutMS;
        }

        @Override
        public Wire wire() {
            return wire;
        }

        @Override
        public Wire wireForIndex() {
            return wire;
        }

        @Override
        public long timeoutMS() {
            return timeoutMS;
        }
    }

    private static final class ExactIndexState {
        private final boolean targetExists;
        private final long publishedPosition;
        private final long lastPublishedSequence;
        private final long lastPhysicalSequence;
        private final int terminalHeader;

        private ExactIndexState(boolean targetExists,
                                long publishedPosition,
                                long lastPublishedSequence,
                                long lastPhysicalSequence,
                                int terminalHeader) {
            this.targetExists = targetExists;
            this.publishedPosition = publishedPosition;
            this.lastPublishedSequence = lastPublishedSequence;
            this.lastPhysicalSequence = lastPhysicalSequence;
            this.terminalHeader = terminalHeader;
        }

        private static ExactIndexState absent() {
            return new ExactIndexState(false, 0, -1, -1, NOT_INITIALIZED);
        }

        private boolean hasPublishedIndex() {
            return lastPublishedSequence >= 0;
        }

        private long publishedIndex(RollCycle rollCycle, int cycle) {
            return rollCycle.toIndex(cycle, lastPublishedSequence);
        }

        private long nextPhysicalIndex(RollCycle rollCycle, int cycle) {
            return rollCycle.toIndex(cycle, lastPhysicalSequence + 1);
        }
    }

    private void requireAbsentExactTargetCanBeCreated(final int targetCycle) {
        final int publishedLast = queue.lastPublishedCycle();
        if (publishedLast == UNSET_CYCLE)
            return;
        final int publishedFirst = queue.firstPublishedCycleWithoutRefresh();
        if (targetCycle < publishedFirst || targetCycle > publishedLast)
            return;
        if (targetCycle == publishedLast)
            throw missingPublishedCycle(targetCycle);
        throw new IllegalStateException("Cannot create absent exact-index cycle " + targetCycle
                + " within retained published range " + publishedFirst + ".." + publishedLast
                + " for queue=" + queue.fileAbsolutePath());
    }

    private void requirePaddedExactStore(final SingleChronicleQueueStore target, final int cycle) {
        if (target.dataVersion() == 0)
            throw new UnsupportedOperationException("Exact-index recovery is not supported for "
                    + "legacy unpadded queue stores: queue=" + queue.fileAbsolutePath()
                    + ", cycle=" + cycle);
    }

    private void writeBytesInternal(@NotNull final BytesStore<?, ?> bytes, boolean metadata, boolean structured) {
        assert writeLock.locked();
        try {
            int safeLength = (int) queue.overlapSize();
            assert count == 0 : "count=" + count;
            openContext(metadata, safeLength, false, structured);

            try {
                final Bytes<?> bytes0 = context.wire().bytes();
                bytes0.readPosition(bytes0.writePosition());
                if (bytes.readRemaining() > bytes0.writeRemaining()) {
                    context.rollbackOnClose();
                    throw new BufferOverflowException();
                }
                bytes0.write(bytes);
            } finally {
                context.close(false, false);
                count = 0;
            }
        } finally {
            context.isClosed = true;
        }
    }

    private void position(final long position, final long startOfMessage) {
        // did the position jump too far forward.
        if (position > store.writePosition() + queue.blockSize())
            throw new IllegalArgumentException("pos: " + position + ", store.writePosition()=" +
                    store.writePosition() + " queue.blockSize()=" + queue.blockSize());
        position0(position, startOfMessage, wire.bytes());
    }

    /**
     * Returns the index of the last appended entry. If no entries have been appended,
     * it throws an exception indicating that no data has been appended yet.
     *
     * @return the last appended index
     */
    @Override
    public long lastIndexAppended() {
        if (lastIndex != Long.MIN_VALUE)
            return lastIndex;

        if (lastPosition == Long.MIN_VALUE || wire == null) {
            throw new IllegalStateException("nothing has been appended, so there is no last index");
        }

        try {
            long sequenceNumber = store.sequenceForPosition(this, lastPosition, true);
            long index = queue.rollCycle().toIndex(cycle, sequenceNumber);
            lastIndex(index);
            return index;
        } catch (Exception e) {
            throw Jvm.rethrow(e);
        }
    }

    /**
     * Returns the current cycle of the queue. If the cycle has not been set, it will determine the
     * cycle based on the last cycle or the current cycle of the queue.
     *
     * @return the current cycle
     */
    @Override
    public int cycle() {
        if (cycle == Integer.MIN_VALUE) {
            if (isClosing() || queue.isClosing())
                return queue.cycle();
            int cycle = this.queue.lastCycle();
            if (cycle < 0)
                cycle = queue.cycle();
            return cycle;
        }
        return cycle;
    }

    /**
     * Returns the associated {@link SingleChronicleQueue} for this appender.
     *
     * @return the queue associated with this appender
     */
    @Override
    @NotNull
    public SingleChronicleQueue queue() {
        return queue;

    }

    /*
     * overridden in delta wire
     */
    @SuppressWarnings("unused")
    void beforeAppend(final Wire wire, final long index) {
    }

    /**
     * Rolls the current cycle of the queue to the specified cycle, performing necessary
     * operations such as writing EOF markers and switching the current wire and store.
     *
     * @param toCycle the target cycle to roll to
     */
    private void rollCycleTo(final int toCycle) {
        rollCycleTo(toCycle, this.cycle > toCycle);
    }

    /**
     * Rolls the current cycle to the specified target cycle. If the cycle is being rolled
     * forward, it writes EOF markers to the current wire before rolling.
     *
     * @param cycle       the target cycle to roll to
     * @param suppressEOF flag to suppress writing EOF markers
     */
    private void rollCycleTo(final int cycle, boolean suppressEOF) {
        rollCycleTo(cycle, suppressEOF, false);
    }

    private void rollCycleTo(final int cycle, boolean suppressEOF, boolean existingOnly) {

        // only a valid check if the wire was set.
        if (this.cycle == cycle)
            throw new AssertionError();

        if (!suppressEOF) {
            assert queue.writeLock().locked();
            store.writeEOF(wire, timeoutMS());
        }

        // A directory scan here could pick up a roll that another writer has yet to publish.
        int lastPublishedCycle = queue.lastPublishedCycle();

        // If we're behind the target cycle, roll forward to the last existing cycle first
        if (lastPublishedCycle != UNSET_CYCLE
                && lastPublishedCycle < cycle
                && lastPublishedCycle != this.cycle) {
            setCycle2(lastPublishedCycle, WireStoreSupplier.CreateStrategy.READ_ONLY);
            if (store == null)
                throw missingPublishedCycle(lastPublishedCycle);
            rollCycleTo(cycle);
        } else {
            // The published roll could have disappeared since we checked it.
            setCycle2(cycle, existingOnly
                    ? WireStoreSupplier.CreateStrategy.READ_ONLY
                    : WireStoreSupplier.CreateStrategy.CREATE);
            if (existingOnly && store == null)
                throw missingPublishedCycle(cycle);
        }
    }

    /**
     * Writes the index for a given position in the queue. This method updates the sequence number
     * for the given index and associates it with the provided position.
     *
     * @param index    the index to write
     * @param position the position associated with the index
     * @throws StreamCorruptedException if the index is corrupted
     */
    void writeIndexForPosition(final long index, final long position) throws StreamCorruptedException {
        long sequenceNumber = queue.rollCycle().toSequenceNumber(index);
        store.setPositionForSequenceNumber(this, sequenceNumber, position);
    }

    private void recordCommittedData(final long index, final long position) throws StreamCorruptedException {
        lastPosition = position;
        lastIndex(index);
        store.writePosition(position);
        writeIndexForPosition(index, position);
    }

    /**
     * Verifies that the index matches the expected sequence number for the given position.
     * Throws an assertion error if the index is incorrect or if a discrepancy is found.
     *
     * @param index    the index to check
     * @param position the position associated with the index
     * @return true if the index is correct, false otherwise
     */
    boolean checkIndex(final long index, final long position) {
        try {
            final long seq1 = queue.rollCycle().toSequenceNumber(index + 1) - 1;
            final long seq2 = store.sequenceForPosition(this, position, true);

            // If the sequence numbers don't match, log an error and perform a linear scan
            if (seq1 != seq2) {
                final long seq3 = store.indexing
                        .linearScanByPosition(wireForIndex, position, 0, 0, true);
                Jvm.error().on(getClass(),
                        "Thread=" + Thread.currentThread().getName() +
                                " pos: " + position +
                                " seq1: " + Long.toHexString(seq1) +
                                " seq2: " + Long.toHexString(seq2) +
                                " seq3: " + Long.toHexString(seq3));

//                System.out.println(store.dump());

                assert seq1 == seq3 : "seq1=" + seq1 + ", seq3=" + seq3;
                assert seq1 == seq2 : "seq1=" + seq1 + ", seq2=" + seq2;

            }
        } catch (@NotNull EOFException | UnrecoverableTimeoutException | StreamCorruptedException e) {
            throw new AssertionError(e);
        }
        return true;
    }

    /**
     * Returns a string representation of the current state of the StoreAppender,
     * including information about the queue, cycle, position, last index, and last position.
     *
     * @return a string representation of the StoreAppender
     */
    @Override
    public String toString() {
        return "StoreAppender{" +
                "queue=" + queue +
                ", cycle=" + cycle +
                ", position=" + positionOfHeader +
                ", lastIndex=" + lastIndex +
                ", lastPosition=" + lastPosition +
                '}';
    }

    /**
     * Sets the internal position and adjusts the {@link Bytes} instance to ensure the write limit
     * and position are properly set. This method is used to manage the position of data within the
     * queue.
     *
     * @param position       the position to set
     * @param startOfMessage the starting position of the message in the bytes
     * @param bytes          the {@link Bytes} instance associated with the current wire
     */
    void position0(final long position, final long startOfMessage, Bytes<?> bytes) {
        this.positionOfHeader = position;
        bytes.writeLimit(bytes.capacity());
        bytes.writePosition(startOfMessage);
    }

    /**
     * Returns the current file associated with this appender. If no store is available,
     * returns null.
     *
     * @return the current file or null if no store is available
     */
    @Override
    public File currentFile() {
        SingleChronicleQueueStore store = this.store;
        return store == null ? null : store.currentFile();
    }

    /**
     * Synchronizes the data to disk by ensuring that any data written to memory is persisted. This
     * method is typically used for {@link MappedBytesStore} instances. If no store or wire is
     * available, this method does nothing.
     */
    @SuppressWarnings("rawtypes")
    @Override
    public void sync() {
        queue.throwIfContextListenerCallbackActive();
        throwExceptionIfClosed();
        if (store == null || wire == null)
            return;

        final Bytes<?> bytes = wire.bytes();
        BytesStore store = bytes.bytesStore();
        if (store instanceof MappedBytesStore) {
            MappedBytesStore mbs = (MappedBytesStore) store;
            MappedFile mappedFile = bytes instanceof MappedBytes ? ((MappedBytes) bytes).mappedFile() : null;
            queue.syncMappedBytesStore(mbs, mappedFile, bytes.writePosition(), lastIndex);
        }
    }

    /**
     * Indicates whether the writing process is complete. This is determined by the context.
     *
     * @return true if writing is complete, false otherwise
     */
    @Override
    public boolean writingIsComplete() {
        return context.writingIsComplete();
    }

    /**
     * Rolls back the current context if the writing process is not complete.
     */
    @Override
    public void rollbackIfNotComplete() {
        queue.throwIfContextListenerCallbackActive();
        context.rollbackIfNotComplete();
    }

    /**
     * Finalizer for the {@link StoreAppender}. If the appender is not properly closed, it rolls
     * back the context and closes the resources, logging a warning.
     */
    private class Finalizer {
        @SuppressWarnings({"deprecation", "removal"})
        @Override
        protected void finalize() throws Throwable {
            super.finalize();
            context.rollbackOnClose();
            warnAndCloseIfNotClosed();
        }
    }

    /**
     * The inner class responsible for managing the context of a write operation in the {@link StoreAppender}.
     * This context handles metadata, buffering, and rollback mechanisms for writing operations.
     */
    final class StoreAppenderContext implements WriteDocumentContext {

        boolean isClosed = true;
        private boolean metaData = false;
        private boolean rollbackOnClose = false;
        private boolean buffered = false;
        @Nullable
        private Wire wire;
        private boolean alreadyClosedFound;
        private StackTrace closedHere;
        private boolean chainedElement;

        /**
         * Checks if the context is empty by examining the read remaining bytes of the wire.
         *
         * @return true if the context is empty, false otherwise
         */
        public boolean isEmpty() {
            Bytes<?> bytes = wire().bytes();
            return bytes.readRemaining() == 0;
        }

        /**
         * Resets the context, clearing all flags and state variables.
         */
        @Override
        public void reset() {
            isClosed = true;
            metaData = false;
            rollbackOnClose = false;
            buffered = false;
            alreadyClosedFound = false;
            chainedElement = false;
        }

        /**
         * Returns the source ID associated with the current queue.
         *
         * @return the source ID
         */
        @Override
        public int sourceId() {
            return StoreAppender.this.sourceId();
        }

        /**
         * Indicates whether the context is currently present. This always returns false as
         * this method is intended for metadata-only contexts.
         *
         * @return false always
         */
        @Override
        public boolean isPresent() {
            return false;
        }

        /**
         * Returns the wire associated with this context.
         *
         * @return the wire for this context
         */
        @Override
        public Wire wire() {
            return wire;
        }

        /**
         * Indicates whether the data being written is metadata.
         *
         * @return true if the data is metadata, false otherwise
         */
        @Override
        public boolean isMetaData() {
            return metaData;
        }

        /**
         * Call this if you have detected an error condition and you want the context rolled back when it is closed, rather than committed
         */
        @Override
        public void rollbackOnClose() {
            this.rollbackOnClose = true;
        }

        /**
         * Closes the context, committing or rolling back the changes depending on the state.
         */
        @Override
        public void close() {
            close(true);
        }

        /**
         * Close this {@link StoreAppenderContext}, finalizing the writing process and releasing
         * resources. Depending on the conditions, this method either commits the written data,
         * rolls it back, or clears the buffer.
         *
         * @param unlock true if the {@link StoreAppender#writeLock} should be unlocked.
         */
        public void close(boolean unlock) {
            close(unlock, true);
        }

        private void close(boolean unlock, boolean releaseOperation) {
            if (!closePreconditionsAreSatisfied()) return;

            // A private buffer owns no mapped lock; writeBytes acquires its own when flushing.
            unlock &= !buffered;
            try {
                handleInterrupts();
                if (handleRollbackOnClose()) return;

                if (wire == StoreAppender.this.wire) {
                    updateHeaderAndIndex();
                } else if (wire != null) {
                    if (buffered) {
                        checkAppendLock();
                        writeBytesWithLock(wire.bytes(), true);
                    } else {
                        writeBytesInternal(wire.bytes(), metaData, true);
                        wire = StoreAppender.this.wire;
                    }
                }
            } catch (InterruptedException e) {
                doRollback();
                Thread.currentThread().interrupt();
                throw new InterruptedRuntimeException(e);
            } catch (StreamCorruptedException | UnrecoverableTimeoutException e) {
                throw new IllegalStateException(e);
            } finally {
                try {
                    // A failed flush must not leave rejected payload in the next document.
                    if (buffered && wire != null)
                        wire.clear();
                } finally {
                    closeCleanup(unlock, releaseOperation);
                }
            }
        }

        /**
         * Rolls back the context when necessary. Returns true if rollback was performed,
         * otherwise false.
         *
         * @return true if rollback was performed, false otherwise
         */
        private boolean handleRollbackOnClose() {
            if (rollbackOnClose) {
                doRollback();
                return true;
            }
            return false;
        }

        /**
         * Ensures that all preconditions for closing the context are satisfied. If not, the method
         * will either skip the closing process or log a warning if the context has already been
         * closed.
         *
         * @return true if preconditions for closing are met, false otherwise
         */
        private boolean closePreconditionsAreSatisfied() {
            if (chainedElement)
                return false;
            if (isClosed) {
                Jvm.warn().on(getClass(), "Already Closed, close was called twice.", new StackTrace("Second close", closedHere));
                alreadyClosedFound = true;
                return false;
            }
            count--;
            if (count > 0)
                return false;

            if (alreadyClosedFound) {
                closedHere = new StackTrace("Closed here");
            }
            return true;
        }

        /**
         * Historically there have been problems with an interrupted thread causing exceptions in calls below, and we
         * saw half-written messages. If interrupt checking is enabled then check if interrupted and handle
         * appropriately.
         */
        private void handleInterrupts() throws InterruptedException {
            final boolean interrupted = checkInterrupts && Thread.currentThread().isInterrupted();
            if (interrupted)
                throw new InterruptedException();
        }

        /**
         * Updates the header and index after writing. Ensures that the correct position is stored
         * and, if needed, notifies listeners about the appending process.
         *
         * @throws StreamCorruptedException if there is an error updating the header
         */
        private void updateHeaderAndIndex() throws StreamCorruptedException {
            if (wire == null) throw new NullPointerException("Wire must not be null");
            if (store == null) throw new NullPointerException("Store must not be null");

            try {
                wire.updateHeader(positionOfHeader, metaData, 0);
            } catch (IllegalStateException e) {
                if (queue.isClosed())
                    return;
                throw e;
            }

            if (!metaData) {
                recordCommittedData(wire.headerNumber(), positionOfHeader);
                if (queue.appenderListener != null) {
                    callAppenderListener();
                }
            } else {
                lastPosition = positionOfHeader;
            }
        }

        /**
         * Performs cleanup tasks after closing the context. This includes setting the write position
         * and unlocking the {@link StoreAppender#writeLock} if needed.
         *
         * @param unlock true if the {@link StoreAppender#writeLock} should be unlocked.
         */
        private void closeCleanup(boolean unlock, boolean releaseOperation) {
            try {
                if (wire != null) {
                    Bytes<?> bytes = wire.bytes();
                    bytes.writePositionForHeader(true);
                }
                isClosed = true;
                if (unlock) {
                    try {
                        writeLock.unlock();
                    } catch (Exception ex) {
                        Jvm.warn().on(getClass(), "Exception while unlocking: ", ex);
                    }
                }
            } finally {
                if (releaseOperation)
                    endWriteOperation();
            }
        }

        /**
         * Calls the appender listener to process the excerpt at the current position.
         * The read and write positions of the wire are preserved during this operation.
         */
        private void callAppenderListener() {
            final Bytes<?> bytes = wire.bytes();
            long rp = bytes.readPosition();
            long wp = bytes.writePosition();
            try {
                queue.appenderListener.onExcerpt(wire, lastIndex);
            } finally {
                bytes.readPosition(rp);
                bytes.writePosition(wp);
            }
        }

        /**
         * Rolls back the current write operation, clearing any data that was written during the
         * current context. This ensures that no incomplete or erroneous data is committed to the
         * queue.
         */
        private void doRollback() {
            if (buffered) {
                assert wire != StoreAppender.this.wire;
                wire.clear();
            } else {
                // zero out all contents...
                final Bytes<?> bytes = wire.bytes();
                try {
                    long clearEnd = bytes.writePosition() + Math.min(1, bytes.writeRemaining());
                    for (long i = positionOfHeader; i < clearEnd; i++)
                        bytes.writeByte(i, (byte) 0);
                    long lastPosition = StoreAppender.this.lastPosition;
                    position0(lastPosition, lastPosition, bytes);
                    ((InternalWire) wire).forceNotInsideHeader();
                } catch (BufferOverflowException | IllegalStateException e) {
                    if (bytes instanceof MappedBytes && ((MappedBytes) bytes).isClosed()) {
                        Jvm.warn().on(getClass(), "Unable to roll back excerpt as it is closed.");
                        return;
                    }
                    throw e;
                }
            }
        }

        @Override
        public int contextCount() {
            if (queue.doubleBuffer)
                throw new IndexNotAvailableException("Context count is unavailable when double buffering because "
                        + "the target cycle is selected when the buffer is flushed");
            return isClosed ? -1 : StoreAppender.this.contextCount();
        }

        /**
         * Returns the index of the current context. If the context is using double buffering, an
         * {@link IndexNotAvailableException} will be thrown as the index is not available in this case.
         *
         * @return the index of the current context or {@link Long#MIN_VALUE} if the index is unavailable
         */
        @Override
        public long index() {
            if (buffered) {
                throw new IndexNotAvailableException("Index is unavailable when double buffering");
            }
            if (this.wire == null)
                return Long.MIN_VALUE;
            if (this.wire.headerNumber() == Long.MIN_VALUE) {
                try {
                    wire.headerNumber(queue.rollCycle().toIndex(cycle, store.lastSequenceNumber(StoreAppender.this)));
                    long headerNumber0 = wire.headerNumber();
                    assert isInsideHeader(this.wire);
                    return isMetaData() ? headerNumber0 : headerNumber0 + 1;
                } catch (IOException e) {
                    throw new IORuntimeException(e);
                }
            }

            return isMetaData() ? Long.MIN_VALUE : this.wire.headerNumber() + 1;
        }

        /**
         * @return true if the context is still open and not yet closed
         */
        @Override
        public boolean isOpen() {
            return !isClosed;
        }

        /**
         * @return true if the context has not been fully completed yet
         */
        @Override
        public boolean isNotComplete() {
            return !isClosed;
        }

        /**
         * Unsupported operation in this context.
         *
         * @throws UnsupportedOperationException if this method is called
         */
        @Override
        public void start(boolean metaData) {
            throw new UnsupportedOperationException();
        }

        /**
         * Sets whether the context is for metadata or not.
         *
         * @param metaData true if the context is for metadata, false otherwise
         */
        public void metaData(boolean metaData) {
            this.metaData = metaData;
        }

        /**
         * @return true if the context is part of a chained operation, false otherwise
         */
        @Override
        public boolean chainedElement() {
            return chainedElement;
        }

        /**
         * Sets whether the context is part of a chained operation.
         *
         * @param chainedElement true if the context is part of a chain, false otherwise
         */
        @Override
        public void chainedElement(boolean chainedElement) {
            this.chainedElement = chainedElement;
        }

        /**
         * @return true if the writing process has been completed and the context is closed
         */
        public boolean writingIsComplete() {
            return isClosed;
        }

        /**
         * Rolls back the context if the writing process was not completed. This ensures that no
         * incomplete data is written to the queue.
         */
        @Override
        public void rollbackIfNotComplete() {
            if (isClosed) return;
            chainedElement = false;
            count = 1;
            rollbackOnClose = true;
            close();
        }
    }
}
