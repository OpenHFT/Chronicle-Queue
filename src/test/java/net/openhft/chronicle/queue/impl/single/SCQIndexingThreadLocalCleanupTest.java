/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.core.threads.CleaningThreadLocal;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Checks that {@link SCQIndexing#performClose()} does not leave tracked thread-local entries on the thread that
 * closes it. The background resource releaser closes stores, and it lives as long as the JVM, so each entry that it
 * holds stays in the global set of {@link CleaningThreadLocal} until the JVM exits. With assertions on, this set grew
 * by two entries for each store that the releaser closed. It made all later tests in the same JVM slower.
 * <p>
 * This test reads private fields of {@link CleaningThreadLocal} and the class name of a lambda in
 * {@link SCQIndexing} through reflection, because Chronicle Core has no public API that shows the tracked entries.
 * The test is brittle: if Chronicle Core renames or changes these fields, or if {@link SCQIndexing} stops using a
 * lambda for the cleanup of its thread locals, this test fails with a reflection error and must be updated. If
 * Chronicle Core adds an accessor for the tracked entries, use the accessor instead.
 */
class SCQIndexingThreadLocalCleanupTest extends QueueTestCommon {

    private static final int CYCLES = 50;

    @Test
    void closeDoesNotLeaveTrackedThreadLocalsOnTheBackgroundReleaser() throws ReflectiveOperationException {
        // CleaningThreadLocal tracks the entries of ordinary threads only when assertions are on
        assumeTrue(Jvm.isAssertEnabled());
        assumeTrue(!Jvm.getBoolean("disable.ctl.orphan.tracking"));

        BackgroundResourceReleaser.releasePendingResources();
        final int before = scqIndexingEntriesOnBackgroundReleaser();

        final File path = new File(OS.getTarget(), "scqIndexingThreadLocalCleanup-" + System.nanoTime());
        final SetTimeProvider timeProvider = new SetTimeProvider();
        try (ChronicleQueue queue = SingleChronicleQueueBuilder.binary(path)
                .testBlockSize()
                .rollCycle(TestRollCycles.TEST_SECONDLY)
                .timeProvider(timeProvider)
                .build();
             ExcerptAppender appender = queue.createAppender()) {
            // each write goes to a new cycle, so the appender releases the store of the previous cycle
            for (int i = 0; i < CYCLES; i++) {
                appender.writeText("msg" + i);
                timeProvider.advanceMillis(1000);
            }
        } finally {
            BackgroundResourceReleaser.releasePendingResources();
            IOTools.deleteDirWithFiles(path);
        }

        assertEquals(before, scqIndexingEntriesOnBackgroundReleaser(),
                "SCQIndexing.performClose() left tracked thread-local entries on the background releaser thread");
    }

    /**
     * Counts the entries that the background releaser thread owns in the thread locals of {@link SCQIndexing}.
     */
    private static int scqIndexingEntriesOnBackgroundReleaser() throws ReflectiveOperationException {
        final Field trackedField = CleaningThreadLocal.class.getDeclaredField("cleaningThreadLocals");
        final Field valuesField = CleaningThreadLocal.class.getDeclaredField("nonCleaningThreadValues");
        final Field cleanupField = CleaningThreadLocal.class.getDeclaredField("cleanup");
        trackedField.setAccessible(true);
        valuesField.setAccessible(true);
        cleanupField.setAccessible(true);

        // the lambdas that SCQIndexing gives to CleaningThreadLocal.withCleanup have names that start with this
        final String lambdaPrefix = SCQIndexing.class.getName() + "$$Lambda";
        final Set<?> tracked = (Set<?>) trackedField.get(null);
        int count = 0;
        // lock in the same order as CleaningThreadLocal: first the global set, then the map of one instance
        synchronized (tracked) {
            for (Object ctl : tracked) {
                if (!cleanupField.get(ctl).getClass().getName().startsWith(lambdaPrefix))
                    continue;
                final Map<?, ?> values = (Map<?, ?>) valuesField.get(ctl);
                synchronized (values) {
                    for (Object thread : values.keySet()) {
                        if (BackgroundResourceReleaser.BACKGROUND_RESOURCE_RELEASER.equals(((Thread) thread).getName()))
                            count++;
                    }
                }
            }
        }
        return count;
    }
}
