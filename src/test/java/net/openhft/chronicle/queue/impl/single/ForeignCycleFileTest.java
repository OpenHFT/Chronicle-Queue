/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.core.time.SystemTimeProvider;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.TailerDirection;
import net.openhft.chronicle.queue.impl.TableStore;
import net.openhft.chronicle.queue.impl.table.Metadata;
import net.openhft.chronicle.queue.impl.table.SingleTableBuilder;
import net.openhft.chronicle.queue.impl.table.SingleTableStore;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.function.ToIntFunction;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A *.cq4 file whose name is not a cycle of the queue's roll cycle (for example a backup copy) must be skipped with a
 * warning, not stop the queue from being opened or refreshed.
 */
public class ForeignCycleFileTest extends QueueTestCommon {

    private static final ToIntFunction<String> INT_NAME = f -> Integer.parseInt(f.substring(0, f.length() - SingleChronicleQueue.SUFFIX.length()));

    private static void touch(File dir, String name) throws IOException {
        assertTrue(new File(dir, name).createNewFile());
    }

    private File queueWithOneMessage() {
        final File dir = getTmpDir();
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.single(dir).rollCycle(RollCycles.FAST_DAILY).testBlockSize().build()) {
            q.createAppender().writeText("hello");
        }
        return dir;
    }

    private void assertReopensAndReads(String stray) throws IOException {
        final File dir = queueWithOneMessage();
        touch(dir, stray);
        expectException("Ignoring " + stray);
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.single(dir).rollCycle(RollCycles.FAST_DAILY).testBlockSize().build()) {
            assertEquals(q.firstCycle(), q.lastCycle());
            final ExcerptTailer tailer = q.createTailer();
            assertEquals("hello", tailer.readText());
            assertNull(tailer.readText());
        }
    }

    @Test
    public void opensQueueWithForeignNameSortingLast() throws IOException {
        assertReopensAndReads("backup.cq4");
    }

    @Test
    public void opensQueueWithSuffixedCopyOfCycleFile() throws IOException {
        final File dir = queueWithOneMessage();
        final String[] names = dir.list((d, n) -> n.endsWith(SingleChronicleQueue.SUFFIX));
        assertEquals(1, names.length);
        final String copy = names[0].replace(SingleChronicleQueue.SUFFIX, "-copy" + SingleChronicleQueue.SUFFIX);
        touch(dir, copy);
        expectException("Ignoring " + copy);
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.single(dir).rollCycle(RollCycles.FAST_DAILY).testBlockSize().build()) {
            assertEquals(q.firstCycle(), q.lastCycle());
            assertEquals("hello", q.createTailer().readText());
        }
    }

    @Test
    public void opensQueueWithForeignNameSortingFirst() throws IOException {
        assertReopensAndReads("0old.cq4");
    }

    @Test
    public void openQueueSurvivesForeignFileAppearing() throws IOException {
        final File dir = getTmpDir();
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.single(dir).rollCycle(RollCycles.FAST_DAILY).testBlockSize().build()) {
            q.createAppender().writeText("hello");
            final int cycle = q.lastCycle();
            touch(dir, "backup.cq4");
            expectException("Ignoring backup.cq4");
            q.refreshDirectoryListing();
            assertEquals(cycle, q.lastCycle());
            assertEquals(cycle, q.firstCycle());
            q.createAppender().writeText("world");
            final ExcerptTailer tailer = q.createTailer();
            assertEquals("hello", tailer.readText());
            assertEquals("world", tailer.readText());
            assertNull(tailer.readText());
        }
    }

    @Test
    public void tailerCrossesCyclesWithForeignFilePresent() throws IOException {
        final File dir = getTmpDir();
        final SetTimeProvider time = new SetTimeProvider("2026/11/24T00:00:00").advanceMillis(1000);
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.single(dir).rollCycle(RollCycles.FAST_HOURLY).timeProvider(time).testBlockSize().build()) {
            q.createAppender().writeText("first");
            time.advanceMillis(TimeUnit.HOURS.toMillis(2));
            q.createAppender().writeText("second");
        }
        touch(dir, "backup.cq4");
        expectException("Ignoring backup.cq4");
        try (SingleChronicleQueue q = SingleChronicleQueueBuilder.single(dir).rollCycle(RollCycles.FAST_HOURLY).timeProvider(time).testBlockSize().build()) {
            assertEquals(q.firstCycle() + 2, q.lastCycle());
            assertEquals(2, q.listCyclesBetween(q.firstCycle(), q.lastCycle()).size());

            final ExcerptTailer forward = q.createTailer();
            assertEquals("first", forward.readText());
            assertEquals("second", forward.readText());
            assertNull(forward.readText());

            final ExcerptTailer backward = q.createTailer().direction(TailerDirection.BACKWARD).toEnd();
            assertEquals("second", backward.readText());
            assertEquals("first", backward.readText());
            assertNull(backward.readText());
        }
    }

    @Test
    public void tableListingSkipsForeignNamesAtBothEnds() throws IOException {
        final File dir = getTmpDir();
        assertTrue(dir.mkdirs() || dir.isDirectory());
        touch(dir, "5.cq4");
        touch(dir, "7.cq4");
        touch(dir, "0old.cq4");
        touch(dir, "backup.cq4");
        expectException("Ignoring 0old.cq4");
        expectException("Ignoring backup.cq4");
        final File tableFile = new File(dir, "dir-list" + SingleTableStore.SUFFIX);
        final TableStore<Metadata.NoMeta> store = SingleTableBuilder.binary(tableFile, Metadata.NoMeta.INSTANCE).build();
        final TableDirectoryListing listing = new TableDirectoryListing(store, dir.toPath(), INT_NAME, SystemTimeProvider.INSTANCE);
        try {
            listing.init();
            listing.refresh(true);
            assertEquals(5, listing.getMinCreatedCycle());
            assertEquals(7, listing.getMaxCreatedCycle());
            // a second refresh still sees the same range
            listing.refresh(true);
            assertEquals(5, listing.getMinCreatedCycle());
            assertEquals(7, listing.getMaxCreatedCycle());
        } finally {
            Closeable.closeQuietly(listing, store);
        }
    }

    @Test
    public void fileSystemListingSkipsForeignNamesAtBothEnds() throws IOException {
        final File dir = getTmpDir();
        assertTrue(dir.mkdirs() || dir.isDirectory());
        touch(dir, "5.cq4");
        touch(dir, "7.cq4");
        touch(dir, "0old.cq4");
        touch(dir, "backup.cq4");
        expectException("Ignoring 0old.cq4");
        expectException("Ignoring backup.cq4");
        final FileSystemDirectoryListing listing = new FileSystemDirectoryListing(dir, INT_NAME, SystemTimeProvider.INSTANCE);
        try {
            listing.refresh(true);
            assertEquals(5, listing.getMinCreatedCycle());
            assertEquals(7, listing.getMaxCreatedCycle());
        } finally {
            listing.close();
        }
    }

    @Test
    public void listingWithOnlyForeignNamesIsEmpty() throws IOException {
        final File dir = getTmpDir();
        assertTrue(dir.mkdirs() || dir.isDirectory());
        touch(dir, "backup.cq4");
        expectException("Ignoring backup.cq4");
        final FileSystemDirectoryListing listing = new FileSystemDirectoryListing(dir, INT_NAME, SystemTimeProvider.INSTANCE);
        try {
            listing.refresh(true);
            assertEquals(TableDirectoryListing.UNSET_MIN_CYCLE, listing.getMinCreatedCycle());
            assertEquals(TableDirectoryListing.UNSET_MAX_CYCLE, listing.getMaxCreatedCycle());
        } finally {
            listing.close();
        }
    }
}
