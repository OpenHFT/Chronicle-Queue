/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.io.SimpleCloseable;
import net.openhft.chronicle.core.time.TimeProvider;

import java.io.File;
import java.util.function.ToIntFunction;

import static net.openhft.chronicle.queue.impl.single.TableDirectoryListing.*;
import static net.openhft.chronicle.queue.impl.single.DirectoryListing.UNSET_CYCLE;

/**
 * The {@code FileSystemDirectoryListing} class is responsible for managing the listing of files
 * in a queue directory on the file system. It tracks the minimum and maximum cycle numbers
 * of created files and provides methods for refreshing the directory state and handling file
 * creation events.
 * <p>
 * This class extends {@link SimpleCloseable} and implements {@link DirectoryListing}, allowing
 * it to manage resources and handle cleanup when closed.
 */
final class FileSystemDirectoryListing extends SimpleCloseable implements DirectoryListing {
    private final File queueDir;
    private final ToIntFunction<String> fileNameToCycleFunction;
    private final TimeProvider time;
    private int minCreatedCycle = Integer.MAX_VALUE;
    private int maxCreatedCycle = UNSET_CYCLE;
    private long lastRefreshTimeMS;

    /**
     * Constructs a {@code FileSystemDirectoryListing} with the specified directory and function
     * for determining cycle numbers from filenames.
     *
     * @param queueDir                The directory containing the queue files.
     * @param fileNameToCycleFunction A function that converts a filename to a cycle number.
     */
    FileSystemDirectoryListing(final File queueDir,
                               final ToIntFunction<String> fileNameToCycleFunction,
                               final TimeProvider time) {
        this.queueDir = queueDir;
        this.fileNameToCycleFunction = fileNameToCycleFunction;
        this.time = time;
    }

    /**
     * Called when a new file is created in the directory, updating the internal cycle tracking.
     *
     * @param file  The newly created file.
     * @param cycle The cycle number associated with the file.
     */
    @Override
    public void onFileCreated(final File file, final int cycle) {
        onRoll(cycle);
    }

    /**
     * Refreshes the directory listing, scanning for queue files and updating the minimum and
     * maximum cycle numbers. If {@code force} is true, forces a directory scan even if conditions
     * for automatic refresh are not met.
     *
     * @param force If true, forces a refresh.
     */
    @Override
    public void refresh(boolean force) {
        lastRefreshTimeMS = time.currentTimeMillis();

        final String[] fileNamesList = queueDir.list();
        // Compare cycle numbers because years starting with '+' sort before four-digit years.
        int min = INITIAL_MIN_CYCLE;
        int max = UNSET_CYCLE;
        if (fileNamesList != null) {
            for (String fileName : fileNamesList) {
                if (fileName.endsWith(SingleChronicleQueue.SUFFIX)) {
                    int cycle = requireCycle(fileNameToCycleFunction.applyAsInt(fileName), "physical cycle");
                    min = Math.min(min, cycle);
                    max = Math.max(max, cycle);
                }
            }
        }

        minCreatedCycle = min;
        maxCreatedCycle = max;
    }

    /**
     * Returns the timestamp of the last refresh in milliseconds since the epoch.
     *
     * @return The timestamp of the last directory refresh.
     */
    @Override
    public long lastRefreshTimeMS() {
        return lastRefreshTimeMS;
    }

    /**
     * Returns the minimum cycle number of the created files in the directory.
     *
     * @return The minimum cycle number.
     */
    @Override
    public int getMinCreatedCycle() {
        // The minimum alone is ambiguous. Integer.MAX_VALUE is a valid cycle.
        return maxCreatedCycle == UNSET_CYCLE ? UNSET_CYCLE : minCreatedCycle;
    }

    /**
     * Returns the maximum cycle number of the created files in the directory.
     *
     * @return The maximum cycle number.
     */
    @Override
    public int getMaxCreatedCycle() {
        return maxCreatedCycle;
    }

    /**
     * Returns the modification count of the directory listing, indicating the number of changes
     * since the last refresh. This implementation returns {@code -1}, as no modification tracking
     * is implemented.
     *
     * @return The modification count, or {@code -1} if unsupported.
     */
    @Override
    public long modCount() {
        return -1;
    }

    /**
     * Updates the cycle tracking when a new cycle is rolled.
     * Adjusts the minimum and maximum cycle numbers based on the provided cycle.
     *
     * @param cycle The new cycle number.
     */
    @Override
    public void onRoll(int cycle) {
        final int validCycle = requireCycle(cycle, "roll cycle");
        minCreatedCycle = Math.min(minCreatedCycle, validCycle);
        maxCreatedCycle = Math.max(maxCreatedCycle, validCycle);
    }
}
