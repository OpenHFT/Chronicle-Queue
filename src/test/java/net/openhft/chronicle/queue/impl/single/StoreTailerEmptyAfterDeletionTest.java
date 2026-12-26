/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.TailerState;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collection;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;

@RunWith(Parameterized.class)
public class StoreTailerEmptyAfterDeletionTest extends QueueTestCommon {

    @Rule
    public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    private final Position initialPosition;
    private final Position operation;

    public StoreTailerEmptyAfterDeletionTest(Position initialPosition, Position operation) {
        this.initialPosition = initialPosition;
        this.operation = operation;
    }

    @Parameterized.Parameters(name = "{1}From{0}")
    public static Collection<Object[]> cases() {
        return Arrays.asList(new Object[][]{
                {Position.START, Position.START},
                {Position.END, Position.START},
                {Position.END, Position.END},
                {Position.START, Position.END}
        });
    }

    @Test
    public void repositionsAfterOfflineQueueDeletion() throws IOException {
        assumeFalse(OS.isWindows());
        verifyEmptyRecovery(false);
        verifyEmptyRecovery(true);
    }

    private void verifyEmptyRecovery(boolean readOnly) throws IOException {
        final SetTimeProvider time = new SetTimeProvider(System.currentTimeMillis());
        final File directory = temporaryFolder.newFolder(readOnly ? "read-only" : "writable");
        try (SingleChronicleQueue writerQueue = newQueue(directory, false, time);
             ExcerptAppender appender = writerQueue.createAppender();
             ExcerptTailer tailer = writerQueue.createTailer()) {
            appender.writeText("only-entry");
            initialPosition.move(tailer);
            assertEquals(initialPosition == Position.START ? appender.lastIndexAppended() : appender.lastIndexAppended() + 1,
                    tailer.index());
        }

        // Deleting the current roll while published metadata survives is not an empty queue;
        // close all handles and remove the full directory before testing empty positioning.
        BackgroundResourceReleaser.releasePendingResources();
        assertTrue("offline deletion includes the published metadata", IOTools.deleteDirWithFiles(directory));
        Files.createDirectory(directory.toPath());
        try (SingleChronicleQueue emptyQueue = newQueue(directory, false, time)) {
            assertEquals("initialise empty metadata before opening a read-only queue", 0, emptyQueue.entryCount());
        }
        BackgroundResourceReleaser.releasePendingResources();

        try (SingleChronicleQueue queue = newQueue(directory, readOnly, time);
             ExcerptTailer tailer = queue.createTailer()) {
            initialPosition.move(tailer);

            for (int attempt = 0; attempt < 3; attempt++) {
                operation.move(tailer);
                assertEquals("public empty-queue index", 0, tailer.index());
                assertEquals("cycle", Integer.MIN_VALUE, tailer.cycle());
                assertEquals("state", TailerState.UNINITIALISED, tailer.state());
                assertNull("the reopened empty queue must not retain a store", tailer.currentFile());
                try (DocumentContext document = tailer.readingDocument()) {
                    assertFalse("empty tailer must not expose a document", document.isPresent());
                }
                assertFalse("a missing position must remain unavailable", tailer.moveToIndex(0));
            }

            time.advanceMillis(RollCycles.FAST_DAILY.lengthInMillis());
            final long nextIndex;
            try (SingleChronicleQueue writerQueue = newQueue(directory, false, time);
                 ExcerptAppender appender = writerQueue.createAppender()) {
                appender.writeText("next-entry");
                nextIndex = appender.lastIndexAppended();
            }
            queue.refreshDirectoryListing();
            operation.move(tailer);
            assertEquals("position in the surviving later cycle",
                    operation == Position.START ? nextIndex : nextIndex + 1, tailer.index());
            if (operation == Position.END) {
                try (DocumentContext document = tailer.readingDocument()) {
                    assertFalse("toEnd must remain after the later message", document.isPresent());
                }
                tailer.toStart();
            }
            try (DocumentContext document = tailer.readingDocument()) {
                assertTrue("the surviving later message must be readable", document.isPresent());
                assertEquals(nextIndex, document.index());
                assertEquals("next-entry", document.wire().getValueIn().text());
            }
        }
    }

    private static SingleChronicleQueue newQueue(File directory, boolean readOnly, SetTimeProvider time) {
        return SingleChronicleQueueBuilder.binary(directory)
                .rollCycle(RollCycles.FAST_DAILY)
                .timeProvider(time)
                .testBlockSize()
                .readOnly(readOnly)
                .build();
    }

    private enum Position {
        START {
            @Override
            void move(ExcerptTailer tailer) {
                tailer.toStart();
            }
        },
        END {
            @Override
            void move(ExcerptTailer tailer) {
                tailer.toEnd();
            }
        };

        abstract void move(ExcerptTailer tailer);
    }
}
