/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.main;

import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueue;
import net.openhft.chronicle.testframework.process.JavaProcessBuilder;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class RefreshMainTest extends QueueTestCommon {

    /**
     * Runs in another process as RefreshMain calls System.exit
     */
    private static int refresh(File dir) throws IOException, InterruptedException {
        final Process process = JavaProcessBuilder.create(RefreshMain.class)
                .withProgramArguments(dir.getAbsolutePath()).start();
        try {
            assertTrue("timed out", process.waitFor(30, TimeUnit.SECONDS));
            return process.exitValue();
        } finally {
            process.destroyForcibly();
        }
    }

    @Test
    public void rejectsADirectoryWithoutAQueue() throws IOException, InterruptedException {
        final File dir = getTmpDir();
        assertTrue(dir.mkdirs());
        Files.write(new File(dir, "a.csv").toPath(), new byte[]{'a'});

        assertEquals(1, refresh(dir));
        assertArrayEquals(new String[]{"a.csv"}, dir.list());
    }

    @Test
    public void refreshesAQueue() throws IOException, InterruptedException {
        final File dir = getTmpDir();
        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(dir).testBlockSize().build();
             ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("hello");
        }
        assertEquals(0, refresh(dir));

        // the metadata can be rebuilt from the roll files
        assertTrue(new File(dir, SingleChronicleQueue.QUEUE_METADATA_FILE).delete());
        assertEquals(0, refresh(dir));
        assertTrue(new File(dir, SingleChronicleQueue.QUEUE_METADATA_FILE).exists());
    }
}
