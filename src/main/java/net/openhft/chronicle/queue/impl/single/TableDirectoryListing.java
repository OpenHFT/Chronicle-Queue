/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.Maths;
import net.openhft.chronicle.core.io.AbstractCloseable;
import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.time.TimeProvider;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.impl.TableStore;
import net.openhft.chronicle.wire.WireType;
import org.jetbrains.annotations.NotNull;

import java.io.File;
import java.nio.file.Path;
import java.util.function.ToIntFunction;

/**
 * TableDirectoryListing manages the cycle metadata for a Chronicle Queue stored in a table.
 * This class is responsible for keeping track of the minimum and maximum cycle numbers created in the queue.
 * It ensures that the cycle information is properly synchronized and updated, allowing for the detection of new files
 * and handling the queue's directory listing.
 */
class TableDirectoryListing extends AbstractCloseable implements DirectoryListing {

    private static final String HIGHEST_CREATED_CYCLE = "listing.highestCycle";
    private static final String LOWEST_CREATED_CYCLE = "listing.lowestCycle";
    private static final String MOD_COUNT = "listing.modCount";
    private static final int LEGACY_UNSET_MAX_CYCLE = Integer.MIN_VALUE;
    static final int INITIAL_MIN_CYCLE = Integer.MAX_VALUE;
    private final TableStore<?> tableStore;
    private final Path queuePath;
    private final ToIntFunction<String> fileNameToCycleFunction;
    private final TimeProvider time;
    private volatile LongValue maxCycleValue;
    private volatile LongValue minCycleValue;
    private volatile LongValue modCount;
    private long lastRefreshTimeMS = 0;

    /**
     * Constructs a new TableDirectoryListing with the specified table store, queue path, and filename to cycle function.
     *
     * @param tableStore The table store that holds the cycle metadata.
     * @param queuePath The path to the Chronicle Queue directory.
     * @param fileNameToCycleFunction Function to convert filenames to cycle numbers.
     */
    TableDirectoryListing(
            final @NotNull TableStore<?> tableStore,
            final Path queuePath,
            final ToIntFunction<String> fileNameToCycleFunction,
            final TimeProvider time) {
        this.tableStore = tableStore;
        this.queuePath = queuePath;
        this.fileNameToCycleFunction = fileNameToCycleFunction;
        this.time = time;

        checkReadOnly(tableStore);
        singleThreadedCheckDisabled(true);
    }

    /**
     * Ensures that this listing is only used for writable queues. Throws an exception if the table store is read-only.
     *
     * @param tableStore The table store to check.
     */
    protected void checkReadOnly(@NotNull TableStore<?> tableStore) {
        if (tableStore.readOnly()) {
            throw new IllegalArgumentException(getClass().getSimpleName() + " should only be used for writable queues");
        }
    }

    /**
     * Initializes the directory listing by acquiring values from the table store.
     */
    @Override
    public void init() {
        throwExceptionIfClosedInSetter();

        tableStore.doWithExclusiveLock(ts -> {
            initLongValues();
            // Older readers recognise an empty queue by Integer.MIN_VALUE in the highest cycle field.
            maxCycleValue.compareAndSwapValue(Long.MIN_VALUE, LEGACY_UNSET_MAX_CYCLE);
            minCycleValue.compareAndSwapValue(Long.MIN_VALUE, INITIAL_MIN_CYCLE);
            if (modCount.getVolatileValue() == Long.MIN_VALUE) {
                modCount.compareAndSwapValue(Long.MIN_VALUE, 0);
            }
            return this;
        });
    }

    /**
     * Acquires the necessary LongValues (maxCycle, minCycle, modCount) from the table store.
     */
    // Metadata keys become visible incrementally to the read-only retry loop.
    // Hold acquisitions in locals until all three succeed so retries do not overwrite and leak
    // partial bindings, and close them in finally on any Throwable without masking the failure.
    protected void initLongValues() {
        // A retry must release partial bindings and replace the previous bindings only on success.
        LongValue maximum = null;
        LongValue minimum = null;
        LongValue modifications;
        boolean failed = true;
        try {
            maximum = tableStore.acquireValueFor(HIGHEST_CREATED_CYCLE);
            minimum = tableStore.acquireValueFor(LOWEST_CREATED_CYCLE);
            modifications = tableStore.acquireValueFor(MOD_COUNT);
            failed = false;
        } finally {
            if (failed)
                Closeable.closeQuietly(maximum, minimum);
        }
        Closeable.closeQuietly(maxCycleValue, minCycleValue, modCount);
        maxCycleValue = maximum;
        minCycleValue = minimum;
        modCount = modifications;
    }

    /**
     * Refreshes the directory listing, updating the cycle values if needed. Only refreshes if the force flag is set.
     *
     * @param force Whether to force a refresh of the directory listing.
     */
    @Override
    public void refresh(final boolean force) {

        if (!force) {
            return;
        }

        while (true) {
            throwExceptionIfClosed();
            tableStore.throwExceptionIfClosed();
            Jvm.safepoint();
            // Older writers update the bounds before the modification count. Check all three around the scan.
            final long observedModCount = modCount.getVolatileValue();
            final long observedStoredMin = minCycleValue.getVolatileValue();
            final long observedStoredMax = maxCycleValue.getVolatileValue();
            // Validate both stored bounds before a refresh can overwrite corrupt metadata.
            final int observedMax = decodeMaxCycle(observedStoredMax);
            decodeMinCycle(observedStoredMin, observedMax);

            final String[] fileNamesList = queuePath.toFile().list();
            // If the scan failed, keep the published bounds and leave the refresh due for retry.
            if (fileNamesList == null)
                return;

            // Compare cycle numbers because years starting with '+' sort before four-digit years.
            int min = INITIAL_MIN_CYCLE;
            int max = UNSET_CYCLE;
            for (String fileName : fileNamesList) {
                if (fileName.endsWith(SingleChronicleQueue.SUFFIX)) {
                    int cycle = requireCycle(fileNameToCycleFunction.applyAsInt(fileName), "physical cycle");
                    min = Math.min(min, cycle);
                    max = Math.max(max, cycle);
                }
            }

            if (observedModCount != modCount.getVolatileValue()
                    || observedStoredMin != minCycleValue.getVolatileValue()
                    || observedStoredMax != maxCycleValue.getVolatileValue()) {
                Jvm.nanoPause();
                continue;
            }

            // Retention can remove older rolls. Lowering the maximum would let writers append to a past cycle.
            if (observedMax != UNSET_CYCLE && max < observedMax)
                throw new IllegalStateException("Highest/current roll " + observedMax
                        + " disappeared while Queue metadata remains");

            // Readers use the maximum to decide whether the queue is empty.
            // Publish the minimum first so they know where to start reading.
            final long storedMax = max == UNSET_CYCLE ? LEGACY_UNSET_MAX_CYCLE : max;
            if (minCycleValue.compareAndSwapValue(observedStoredMin, min)
                    && maxCycleValue.compareAndSwapValue(observedStoredMax, storedMax)) {
                modCount.addAtomicValue(1);
                lastRefreshTimeMS = time.currentTimeMillis();
                return;
            }
            Jvm.nanoPause();
        }
    }

    /**
     * Handles the creation of a new file by updating the cycle metadata.
     *
     * @param file  The file that was created.
     * @param cycle The cycle associated with the file.
     */
    @Override
    public void onFileCreated(final File file, final int cycle) {
        onRoll(cycle);
    }

    /**
     * Updates the minimum and maximum cycle values when the queue rolls to a new cycle.
     *
     * @param cycle The new cycle number.
     */
    @Override
    public void onRoll(int cycle) {
        final int validCycle = requireCycle(cycle, "roll cycle");
        minCycleValue.setMinValue(validCycle);
        maxCycleValue.setMaxValue(validCycle);
        modCount.addAtomicValue(1);
    }

    /**
     * Returns the timestamp of the last directory listing refresh.
     *
     * @return The last refresh time in milliseconds.
     */
    @Override
    public long lastRefreshTimeMS() {
        return lastRefreshTimeMS;
    }

    /**
     * QUEUE-205 (HIGH-5): rewrites the published cycle bounds after an offline fork repair has quarantined
     * cycles above the fork cycle. {@link #refresh(boolean)} deliberately refuses to lower a published maximum
     * whose file disappeared while metadata survives; an offline, quiesced repair is the one supported operation
     * that lowers it, so it publishes the new bounds explicitly and increments {@code listing.modCount} so every
     * cached reader re-reads the listing.
     * <p>
     * Must only be called while no writer, reader or mapped store is open on the queue directory.
     *
     * @param minCycle lowest retained cycle, or {@link DirectoryListing#UNSET_CYCLE} when no cycle remains
     * @param maxCycle highest retained cycle, or {@link DirectoryListing#UNSET_CYCLE} when no cycle remains
     */
    void repairBoundsAfterOfflineFork(final int minCycle, final int maxCycle) {
        throwExceptionIfClosedInSetter();
        final boolean empty = maxCycle == UNSET_CYCLE;
        if (empty != (minCycle == UNSET_CYCLE))
            throw new IllegalArgumentException("Both bounds must be set or both unset: min=" + minCycle + ", max=" + maxCycle);
        if (!empty) {
            requireCycle(minCycle, LOWEST_CREATED_CYCLE);
            requireCycle(maxCycle, HIGHEST_CREATED_CYCLE);
            if (minCycle > maxCycle)
                throw new IllegalArgumentException("minCycle " + minCycle + " > maxCycle " + maxCycle);
        }
        tableStore.doWithExclusiveLock(ts -> {
            if (maxCycleValue == null)
                initLongValues();
            // Publish minimum before maximum, matching refresh(): a read-only tailer must never pair a new maximum
            // with a stale minimum.
            minCycleValue.setOrderedValue(empty ? INITIAL_MIN_CYCLE : minCycle);
            maxCycleValue.setOrderedValue(empty ? LEGACY_UNSET_MAX_CYCLE : maxCycle);
            modCount.addAtomicValue(1);
            return this;
        });
        lastRefreshTimeMS = time.currentTimeMillis();
    }

    /**
     * Returns the highest cycle number created in the queue.
     *
     * @return The highest created cycle.
     */
    @Override
    public int getMaxCreatedCycle() {
        return getMaxCycleValue();
    }

    /**
     * Returns the lowest cycle number created in the queue.
     *
     * @return The lowest created cycle.
     */
    @Override
    public int getMinCreatedCycle() {
        return getMinCycleValue();
    }

    /**
     * Returns the modification count, representing how many times the directory listing has been modified.
     *
     * @return The modification count.
     */
    @Override
    public long modCount() {
        return modCount.getVolatileValue();
    }

    /**
     * Provides a string representation of the table store's content in binary format.
     *
     * @return A string representing the table store's content.
     */
    @Override
    public String toString() {
        return tableStore.dump(WireType.BINARY_LIGHT);
    }

    /**
     * Closes the directory listing by releasing resources associated with the LongValues.
     */
    protected void performClose() {
        Closeable.closeQuietly(minCycleValue, maxCycleValue, modCount);
    }

    /**
     * Returns the volatile value of the maximum cycle.
     *
     * @return The maximum cycle value.
     */
    private int getMaxCycleValue() {
        // A reader can see Long.MIN_VALUE before the writer initialises the field. Narrowing it to int would give cycle zero.
        return decodeMaxCycle(maxCycleValue.getVolatileValue());
    }

    /**
     * Returns the volatile value of the minimum cycle.
     *
     * @return The minimum cycle value.
     */
    private int getMinCycleValue() {
        // Integer.MAX_VALUE can be a real first cycle. Check the maximum on both sides of the read
        // so we can retry if another writer publishes the first roll in between.
        while (true) {
            final long storedMax = maxCycleValue.getVolatileValue();
            final int maximum = decodeMaxCycle(storedMax);
            final long storedMin = minCycleValue.getVolatileValue();
            if (storedMax == maxCycleValue.getVolatileValue())
                return decodeMinCycle(storedMin, maximum);
            Jvm.nanoPause();
        }
    }

    private static int decodeMaxCycle(final long storedCycle) {
        if (storedCycle == Long.MIN_VALUE
                || storedCycle == LEGACY_UNSET_MAX_CYCLE
                || storedCycle == UNSET_CYCLE)
            return UNSET_CYCLE;
        return requireCycle(storedCycle, HIGHEST_CREATED_CYCLE);
    }

    private static int decodeMinCycle(final long storedCycle, final int maximumCycle) {
        if (maximumCycle == UNSET_CYCLE) {
            if (storedCycle != Long.MIN_VALUE && storedCycle != UNSET_CYCLE)
                requireCycle(storedCycle, LOWEST_CREATED_CYCLE);
            return UNSET_CYCLE;
        }
        return requireCycle(storedCycle, LOWEST_CREATED_CYCLE);
    }

    static int requireCycle(final long cycle, final String fieldName) {
        try {
            return Maths.toUInt31(cycle);
        } catch (ArithmeticException e) {
            throw new IllegalStateException("Invalid UInt31 cycle in " + fieldName + ": " + cycle, e);
        }
    }
}
