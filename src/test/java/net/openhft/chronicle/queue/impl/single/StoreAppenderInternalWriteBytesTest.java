/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.core.time.TimeProvider;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.wire.DocumentContext;
import org.jetbrains.annotations.NotNull;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static java.lang.String.format;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST4_SECONDLY;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeNotNull;
import static org.junit.Assume.assumeTrue;

public class StoreAppenderInternalWriteBytesTest extends QueueTestCommon {

    private static final int MESSAGES_TO_WRITE = 200;

    @Before
    public void check64bit() {
        assumeTrue(Jvm.is64bit());
    }

    @Override
    @Before
    public void threadDump() {
        super.threadDump();
    }

    @Test
    public void internalWriteBytesShouldBeIdempotentUnderConcurrentUpdates() throws InterruptedException {
        testInternalWriteBytes(5, true);
    }

    @Test
    public void internalWriteBytesShouldBeIdempotent() throws InterruptedException {
        testInternalWriteBytes(5, false);
    }

    private void testInternalWriteBytes(int numCopiers, boolean concurrent) throws InterruptedException {
        final Path sourceDir = IOTools.createTempDirectory("sourceQueue");
        final Path destinationDir = IOTools.createTempDirectory("destinationQueue");
        /**
         final Path sourceDir = Paths.get("/dev/shm/sourceQueue");
         final Path destinationDir = Paths.get("/dev/shm/destinationQueue");
         IOTools.deleteDirWithFiles(sourceDir.toFile());
         IOTools.deleteDirWithFiles(destinationDir.toFile());
         */

        long firstIndex = populateSourceQueue(sourceDir);
        expectException("index=0x" + Long.toHexString(firstIndex) + ", existing length=13, supplied length=13 (same length, different bytes)");

        copySourceToDestination(numCopiers, concurrent, sourceDir, destinationDir);

        assertQueueContentsAreTheSame(sourceDir, destinationDir);

        IOTools.deleteDirWithFiles(sourceDir.toFile());
        IOTools.deleteDirWithFiles(destinationDir.toFile());
    }

    private void copySourceToDestination(int numCopiers, boolean concurrent, Path sourceDir, Path destinationDir) throws InterruptedException {
        ExecutorService es = newFixedThreadPool(concurrent ? numCopiers : 1);
        try {
            List<Future<?>> copierFutures = new ArrayList<>();
            for (int i = 0; i < numCopiers; i++) {
                copierFutures.add(es.submit(new QueueCopier(sourceDir, destinationDir, i)));
            }
            copierFutures.forEach(future -> {
                try {
                    future.get();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
        } finally {
            es.shutdown();
            assert es.awaitTermination(30, TimeUnit.SECONDS) : "Copier threads didn't stop";
        }
    }

    private void assertQueueContentsAreTheSame(Path sourceDir, Path destinationDir) {
        try (final ChronicleQueue sourceQueue = createQueue(sourceDir, null);
             final ChronicleQueue destinationQueue = createQueue(destinationDir)) {
//            System.out.println(destinationQueue.dump());
            /*
             * Normalise destination EOFs first
             *
             * part of the contract with {@link net.openhft.chronicle.queue.impl.single.StoreAppender.writeBytes(long, net.openhft.chronicle.bytes.BytesStore)}
             */
            try (final ExcerptAppender appender = destinationQueue.createAppender()) {
                appender.normaliseEOFs();
            }

            try (final ExcerptTailer sourceTailer = sourceQueue.createTailer();
                 final ExcerptTailer destinationTailer = destinationQueue.createTailer()) {
                Bytes<?> sourceBuffer = Bytes.allocateElasticOnHeap(1024);
                Bytes<?> destinationBuffer = Bytes.allocateElasticOnHeap(1024);
                for (int i = 0; i < MESSAGES_TO_WRITE; i++) {
                    sourceBuffer.clear();
                    destinationBuffer.clear();
                    long sourceIndex = sourceTailer.index();
                    long destinationIndex = destinationTailer.index();
                    assert sourceTailer.readBytes(sourceBuffer) : "Source queue is shorter than expected";
                    assert destinationTailer.readBytes(destinationBuffer) : "Destination queue is shorter than expected";
                    final String s = destinationBuffer.toString();
                    assertEquals(format("Mismatch at index %s/%s was %s", Long.toHexString(sourceIndex), Long.toHexString(destinationIndex), s),
                            sourceBuffer.toString(), i == 0 ? s.replaceAll(" - .*", "") : s);
                }
            }
        }
    }

    private class QueueCopier implements Runnable {

        private final Path sourceDir;
        private final Path destinationDir;
        private final int copyId;

        QueueCopier(Path sourceDir, Path destinationDir, int copyId) {
            this.sourceDir = sourceDir;
            this.destinationDir = destinationDir;
            this.copyId = copyId;
        }

        @Override
        public void run() {
//            LOGGER.info("Starting copier...");
            try (final ChronicleQueue sourceQueue = createQueue(sourceDir, null);
                 final ChronicleQueue destinationQueue = createQueue(destinationDir, null)) {
                try (final ExcerptTailer sourceTailer = sourceQueue.createTailer();
                     final ExcerptTailer destinationTailer = destinationQueue.createTailer();
                     final ExcerptAppender destinationAppender = destinationQueue.createAppender()) {
                    Bytes<?> buffer = Bytes.allocateElasticOnHeap(1024);
                    Bytes<?> prev = Bytes.allocateElasticOnHeap(1024);
                    final long firstIndex = sourceQueue.firstIndex();
                    long index;
                    while (true) {
                        buffer.clear();
                        index = sourceTailer.index();
                        if (!sourceTailer.readBytes(buffer)) {
                            break;
                        }
                        index = sourceTailer.lastReadIndex();

                        if (prev.contentEquals(buffer))
                            fail("duplicate " + buffer);
                        // Compete with different content at one index. All subsequent retries must be silent.
                        if (index == firstIndex)
                            buffer.append(" - ").append(copyId);
                        ((InternalAppender) destinationAppender).writeBytes(index, buffer);
                        try (@NotNull DocumentContext dc = destinationTailer.readingDocument()) {
                            if (!dc.isPresent()) {
                                fail("no write " + buffer);
                            }
                            final long dtIndex = destinationTailer.index();
                            if (dtIndex != index)
                                assertEquals(Long.toHexString(index), Long.toHexString(dtIndex));
                        }
                        prev.clear().append(buffer);
//                        if (false && index %17 == 0) {
                        try (final ChronicleQueue dq = createQueue(destinationDir, null);
                             final ExcerptAppender da = dq.createAppender()) {
                            assumeNotNull(dq);
                            assumeNotNull(da);
                        }
                        //                      }
                    }
                }
            }
//            LOGGER.info("Copier finished");
        }
    }

    private long populateSourceQueue(Path queueDir) {
        Jvm.debug().on(getClass(), "Populating source queue...");
        try (final ChronicleQueue queue = createQueue(queueDir);
             final ExcerptAppender appender = queue.createAppender()) {
            Bytes<?> buffer = Bytes.allocateElasticOnHeap(1024);
            for (int i = 0; i < MESSAGES_TO_WRITE; i++) {
                if (i == MESSAGES_TO_WRITE / 3 || i == 2 * MESSAGES_TO_WRITE / 3) {
                    Jvm.pause(1000);
                }
                buffer.clear();
                buffer.write(messageForIndex(i));
                appender.writeBytes(buffer);
            }
            return queue.firstIndex();
        }
    }

    private byte[] messageForIndex(long index) {
        return format("Message %d", index).getBytes(StandardCharsets.UTF_8);
    }

    private SingleChronicleQueue createQueue(Path queueDir) {
        return createQueue(queueDir, null);
    }

    @NotNull
    private SingleChronicleQueue createQueue(Path queueDir, TimeProvider timeProvider) {
        return SingleChronicleQueueBuilder
                .binary(queueDir)
                .rollCycle(TEST4_SECONDLY)
                .timeProvider(timeProvider)
                .testBlockSize()
                .build();
    }
}
