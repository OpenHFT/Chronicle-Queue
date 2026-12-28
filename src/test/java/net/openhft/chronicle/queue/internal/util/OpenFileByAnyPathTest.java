/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.internal.util;

import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import net.openhft.chronicle.queue.util.FileState;
import net.openhft.chronicle.queue.util.FileUtil;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST_SECONDLY;
import static org.junit.Assert.*;
import static org.junit.Assume.assumeTrue;

/**
 * An open roll file has to be recognised however the path to the queue is written.
 */
public class OpenFileByAnyPathTest extends QueueTestCommon {
    private File dir;
    private List<String> rollFiles;

    @Before
    public void createQueue() throws IOException {
        assumeTrue(InternalFileUtil.getAllOpenFilesIsSupportedOnOS());
        dir = getTmpDir().getCanonicalFile();
        final SetTimeProvider clock = new SetTimeProvider(1_000_000_000L);
        try (ChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(TEST_SECONDLY).timeProvider(clock).testBlockSize().build();
             ExcerptAppender appender = queue.createAppender()) {
            for (int i = 0; i < 3; i++) {
                appender.writeText("text " + i);
                clock.advanceMillis(1000);
            }
        }
        try (Stream<Path> files = Files.list(dir.toPath())) {
            rollFiles = files.map(p -> p.getFileName().toString())
                    .filter(n -> n.endsWith(".cq4")).sorted().collect(Collectors.toList());
        }
        assertEquals(3, rollFiles.size());
    }

    @Test
    public void realPath() throws IOException {
        assertOpenFileIsKept(dir);
    }

    @Test
    public void pathWithDot() throws IOException {
        assertOpenFileIsKept(new File(dir, "."));
    }

    @Test
    public void pathWithParent() throws IOException {
        assertOpenFileIsKept(new File(dir, "../" + dir.getName()));
    }

    @Test
    public void pathThroughSymbolicLink() throws IOException {
        final Path link = getTmpDir().toPath();
        Files.createDirectories(link.getParent());
        Files.createSymbolicLink(link, dir.toPath());
        try {
            assertOpenFileIsKept(link.toFile());
        } finally {
            Files.delete(link);
        }
    }

    @SuppressWarnings("try")
    private void assertOpenFileIsKept(File queuePath) throws IOException {
        final File open = new File(queuePath, rollFiles.get(1));
        try (RandomAccessFile ignored = new RandomAccessFile(new File(dir, rollFiles.get(1)), "r")) {
            assertEquals(FileState.OPEN, FileUtil.state(open));
            assertEquals(Collections.singletonList(new File(queuePath, rollFiles.get(0))),
                    FileUtil.removableRollFileCandidates(queuePath).collect(Collectors.toList()));
        }
        assertEquals(FileState.CLOSED, FileUtil.state(open));
        assertEquals(3, FileUtil.removableRollFileCandidates(queuePath).count());
    }
}
