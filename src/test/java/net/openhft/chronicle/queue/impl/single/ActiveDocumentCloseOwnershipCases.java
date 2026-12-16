/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.core.io.ClosedIllegalStateException;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Runs in a fresh JVM with document ownership enabled by ActiveDocumentCloseOwnershipTest. */
public class ActiveDocumentCloseOwnershipCases extends QueueTestCommon {

    @Test
    public void queueCloseWaitsForDocumentAppendLockCheck() throws Exception {
        closeDuringAppendLockCheck(false);
    }

    @Test
    public void queueCloseWaitsForIndexedAppendLockCheck() throws Exception {
        closeDuringAppendLockCheck(true);
    }

    private void closeDuringAppendLockCheck(boolean indexed) throws Exception {
        expectException("ms waiting for active documents");
        final CountDownLatch checking = new CountDownLatch(1);
        final CountDownLatch resume = new CountDownLatch(1);
        final AtomicBoolean released = new AtomicBoolean();
        final WriteLock lock = new NoOpWriteLock() {
            @Override
            public boolean locked() {
                checking.countDown();
                try {
                    assertTrue(resume.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                assertFalse("Append lock was released during its first read", released.get());
                return true;
            }

            @Override
            public void close() {
                released.set(true);
            }
        };
        final SingleChronicleQueueBuilder builder = new SingleChronicleQueueBuilder() {
            @Override
            public WriteLock appendLock() {
                return lock;
            }
        };
        final ExecutorService pool = Executors.newSingleThreadExecutor();
        final SingleChronicleQueue queue = builder.path(getTmpDir()).testBlockSize().timeoutMS(100L).build();
        try {
            final StoreAppender writer = (StoreAppender) queue.createAppender();
            writer.singleThreadedCheckDisabled(true);
            final Future<?> attempt = pool.submit(() -> {
                try {
                    if (indexed)
                        writer.writeBytes(0L, Bytes.empty());
                    else
                        writer.writingDocument().close();
                    fail("A held append lock must reject the write");
                } catch (IllegalStateException expected) {
                    assertTrue(expected.toString(), expected.getMessage().contains("locked: unable to append"));
                }
            });
            assertTrue(checking.await(5, TimeUnit.SECONDS));
            queue.close();
            assertFalse("Close must be deferred until the lock check returns", released.get());
            resume.countDown();
            attempt.get(5, TimeUnit.SECONDS);
            assertTrue("Rejected write must release ownership", released.get());
            assertTrue(writer.isClosed());
        } finally {
            resume.countDown();
            queue.close();
            shutdownPool(pool);
        }
    }

    @Test
    public void queueCloseDuringActiveWriteLetsOwnerCommitReleasesLockAndRefusesNewWriters() throws Exception {
        final File dir = getTmpDir();
        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            final SingleChronicleQueue queue = open(dir, 1_500L);
            final ExcerptAppender ownerAppender = queue.createAppender();
            final ExcerptAppender lateAppender = queue.createAppender();
            ownerAppender.singleThreadedCheckDisabled(true);
            lateAppender.singleThreadedCheckDisabled(true);

            final CountDownLatch ownerInsideDocument = new CountDownLatch(1);
            final CountDownLatch allowOwnerFinish = new CountDownLatch(1);

            final Future<?> writerFuture = pool.submit(() -> {
                try (DocumentContext dc = ownerAppender.writingDocument()) {
                    ownerInsideDocument.countDown();
                    assertTrue(allowOwnerFinish.await(5, TimeUnit.SECONDS));
                    dc.wire().getValueOut().text("committed-before-close");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            assertTrue(ownerInsideDocument.await(5, TimeUnit.SECONDS));

            final Future<?> closerFuture = pool.submit(queue::close);
            try {
                awaitTrue(queue::isClosing, 5_000L);

                // Closer must wait while the active write document is still open.
                assertFalse("queue.close() must wait for active document owner", closerFuture.isDone());

                // New work arriving once close has started must be refused immediately without publishing.
                try {
                    lateAppender.writingDocument();
                    fail("Expected ClosedIllegalStateException for writingDocument() after queue close started");
                } catch (ClosedIllegalStateException expected) {
                    // expected
                }
                final Bytes<?> refusedBytes = Bytes.allocateElasticOnHeap(16);
                try {
                    refusedBytes.writeUtf8("refused-raw");
                    try {
                        lateAppender.writeBytes(refusedBytes);
                        fail("Expected ClosedIllegalStateException for writeBytes() after queue close started");
                    } catch (ClosedIllegalStateException expected) {
                        // expected
                    }
                } finally {
                    refusedBytes.releaseLast();
                }
            } finally {
                allowOwnerFinish.countDown();
            }
            writerFuture.get(5, TimeUnit.SECONDS);
            closerFuture.get(5, TimeUnit.SECONDS);

            // Reopen: write lock must be free and the committed record delivered exactly once.
            try (SingleChronicleQueue reopened = open(dir, 1_500L);
                 ExcerptAppender nextWriter = reopened.createAppender();
                 ExcerptTailer tailer = reopened.createTailer()) {
                nextWriter.writeText("after-reopen");
                assertEquals("committed-before-close", tailer.readText());
                assertEquals("after-reopen", tailer.readText());
                assertNull(tailer.readText());
            }
        } finally {
            shutdownPool(pool);
        }
    }

    @Test
    public void queueCloseDuringActiveWriteLetsOwnerRollbackAndReleasesLock() throws Exception {
        final File dir = getTmpDir();
        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            final SingleChronicleQueue queue = open(dir, 1_500L);
            final ExcerptAppender ownerAppender = queue.createAppender();
            final ExcerptAppender lateAppender = queue.createAppender();
            ownerAppender.singleThreadedCheckDisabled(true);
            lateAppender.singleThreadedCheckDisabled(true);

            final CountDownLatch ownerInsideDocument = new CountDownLatch(1);
            final CountDownLatch allowOwnerRollback = new CountDownLatch(1);

            final Future<?> writerFuture = pool.submit(() -> {
                try (DocumentContext dc = ownerAppender.writingDocument()) {
                    dc.wire().getValueOut().text("rolled-back-before-close");
                    ownerInsideDocument.countDown();
                    assertTrue(allowOwnerRollback.await(5, TimeUnit.SECONDS));
                    dc.rollbackOnClose();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            assertTrue(ownerInsideDocument.await(5, TimeUnit.SECONDS));

            final Future<?> closerFuture = pool.submit(queue::close);
            try {
                awaitTrue(queue::isClosing, 5_000L);
                assertFalse("queue.close() must wait for active document rollback", closerFuture.isDone());

                try {
                    lateAppender.writingDocument();
                    fail("Expected ClosedIllegalStateException for writingDocument() after queue close started");
                } catch (ClosedIllegalStateException expected) {
                    // expected
                }
            } finally {
                allowOwnerRollback.countDown();
            }
            writerFuture.get(5, TimeUnit.SECONDS);
            closerFuture.get(5, TimeUnit.SECONDS);

            // Reopen: write lock must be released and rolled-back record must be absent.
            try (SingleChronicleQueue reopened = open(dir, 1_500L);
                 ExcerptAppender nextWriter = reopened.createAppender();
                 ExcerptTailer tailer = reopened.createTailer()) {
                nextWriter.writeText("post-rollback");
                assertEquals("post-rollback", tailer.readText());
                assertNull(tailer.readText());
            }
        } finally {
            shutdownPool(pool);
        }
    }

    @Test
    public void appenderCloseDuringActiveWriteLetsOwnerFinishAndUnlocksWriteLock() throws Exception {
        final File dir = getTmpDir();
        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try (SingleChronicleQueue queue = open(dir, 1_500L)) {
            final ExcerptAppender appender = queue.createAppender();
            appender.singleThreadedCheckDisabled(true);

            final CountDownLatch ownerInsideDocument = new CountDownLatch(1);
            final CountDownLatch allowOwnerCommit = new CountDownLatch(1);

            final Future<?> writerFuture = pool.submit(() -> {
                try (DocumentContext dc = appender.writingDocument()) {
                    ownerInsideDocument.countDown();
                    assertTrue(allowOwnerCommit.await(5, TimeUnit.SECONDS));
                    dc.wire().getValueOut().text("appender-commit");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            assertTrue(ownerInsideDocument.await(5, TimeUnit.SECONDS));

            final Future<?> closerFuture = pool.submit(appender::close);
            try {
                awaitTrue(appender::isClosing, 5_000L);
                assertFalse("appender.close() must wait for active write document", closerFuture.isDone());

                try {
                    appender.writingDocument();
                    fail("Expected ClosedIllegalStateException on closing appender");
                } catch (ClosedIllegalStateException expected) {
                    // expected
                }
            } finally {
                allowOwnerCommit.countDown();
            }
            writerFuture.get(5, TimeUnit.SECONDS);
            closerFuture.get(5, TimeUnit.SECONDS);

            try (ExcerptAppender nextWriter = queue.createAppender();
                 ExcerptTailer tailer = queue.createTailer()) {
                nextWriter.writeText("next-writer");
                assertEquals("appender-commit", tailer.readText());
                assertEquals("next-writer", tailer.readText());
                assertNull(tailer.readText());
            }
        } finally {
            shutdownPool(pool);
        }
    }

    @Test
    public void queueCloseDuringActiveNamedReadKeepsBytesAndCheckpointAliveUntilReaderCloses() throws Exception {
        final File dir = getTmpDir();
        try (SingleChronicleQueue setup = open(dir, 1_500L);
             ExcerptAppender writer = setup.createAppender()) {
            writer.writeText("msg-1");
            writer.writeText("msg-2");
        }

        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            final SingleChronicleQueue queue = open(dir, 1_500L);
            final ExcerptTailer reader = queue.createTailer("checkpoint-close");
            final ExcerptTailer lateReader = queue.createTailer();
            reader.singleThreadedCheckDisabled(true);
            lateReader.singleThreadedCheckDisabled(true);

            final CountDownLatch readerInsideDocument = new CountDownLatch(1);
            final CountDownLatch allowReaderFinish = new CountDownLatch(1);

            final Future<String> readerFuture = pool.submit(() -> {
                try (DocumentContext dc = reader.readingDocument()) {
                    assertTrue(dc.isPresent());
                    readerInsideDocument.countDown();
                    assertTrue(allowReaderFinish.await(5, TimeUnit.SECONDS));
                    return dc.wire().getValueIn().text();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            assertTrue(readerInsideDocument.await(5, TimeUnit.SECONDS));

            final Future<?> closerFuture = pool.submit(queue::close);
            try {
                awaitTrue(queue::isClosing, 5_000L);
                assertFalse("queue.close() must wait for active read document", closerFuture.isDone());

                try {
                    lateReader.readingDocument();
                    fail("Expected ClosedIllegalStateException for readingDocument() after queue close started");
                } catch (ClosedIllegalStateException expected) {
                    // expected
                }
            } finally {
                allowReaderFinish.countDown();
            }
            assertEquals("msg-1", readerFuture.get(5, TimeUnit.SECONDS));
            closerFuture.get(5, TimeUnit.SECONDS);

            // Reopen named tailer: checkpoint must have advanced past msg-1 to msg-2.
            try (SingleChronicleQueue reopened = open(dir, 1_500L);
                 ExcerptTailer resumed = reopened.createTailer("checkpoint-close")) {
                assertEquals("msg-2", resumed.readText());
                assertNull(resumed.readText());
            }
        } finally {
            shutdownPool(pool);
        }
    }

    @Test
    public void tailerCloseDuringActiveReadKeepsBytesAliveUntilReaderFinishes() throws Exception {
        final File dir = getTmpDir();
        try (SingleChronicleQueue setup = open(dir, 1_500L);
             ExcerptAppender writer = setup.createAppender()) {
            writer.writeText("payload-1");
        }

        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try (SingleChronicleQueue queue = open(dir, 1_500L)) {
            final ExcerptTailer tailer = queue.createTailer();
            tailer.singleThreadedCheckDisabled(true);

            final CountDownLatch readerInsideDocument = new CountDownLatch(1);
            final CountDownLatch allowReaderFinish = new CountDownLatch(1);

            final Future<String> readerFuture = pool.submit(() -> {
                try (DocumentContext dc = tailer.readingDocument()) {
                    assertTrue(dc.isPresent());
                    readerInsideDocument.countDown();
                    assertTrue(allowReaderFinish.await(5, TimeUnit.SECONDS));
                    return dc.wire().getValueIn().text();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            assertTrue(readerInsideDocument.await(5, TimeUnit.SECONDS));

            final Future<?> closerFuture = pool.submit(tailer::close);
            try {
                awaitTrue(tailer::isClosing, 5_000L);
                assertFalse("tailer.close() must wait for active read document", closerFuture.isDone());
            } finally {
                allowReaderFinish.countDown();
            }
            assertEquals("payload-1", readerFuture.get(5, TimeUnit.SECONDS));
            closerFuture.get(5, TimeUnit.SECONDS);
        } finally {
            shutdownPool(pool);
        }
    }

    @Test
    public void queueCloseLogsBoundedDiagnosticWhenActiveOwnerNeverResponds() throws Exception {
        expectException("Timed out after ");
        final File dir = getTmpDir();
        final ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            final SingleChronicleQueue queue = open(dir, 200L);
            final ExcerptTailer tailer;
            try (ExcerptAppender writer = queue.createAppender()) {
                writer.writeText("stalled-read");
            }
            tailer = queue.createTailer();
            tailer.singleThreadedCheckDisabled(true);

            final CountDownLatch readerInsideDocument = new CountDownLatch(1);
            final CountDownLatch releaseStalledThread = new CountDownLatch(1);

            final Future<String> stalledReader = pool.submit(() -> {
                try (DocumentContext dc = tailer.readingDocument()) {
                    assertTrue(dc.isPresent());
                    readerInsideDocument.countDown();
                    assertTrue(releaseStalledThread.await(5, TimeUnit.SECONDS));
                    return dc.wire().getValueIn().text();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            assertTrue(readerInsideDocument.await(5, TimeUnit.SECONDS));

            final long startNs = System.nanoTime();
            try {
                queue.close();
            } finally {
                releaseStalledThread.countDown();
            }
            final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);
            assertTrue("Expected queue.close() to wait at least 150 ms before diagnostic timeout, took " + elapsedMs + " ms",
                    elapsedMs >= 150L);
            assertTrue("Expected queue.close() to stay bounded after timeout, took " + elapsedMs + " ms",
                    elapsedMs < 2_500L);

            assertEquals("stalled-read", stalledReader.get(5, TimeUnit.SECONDS));
            assertNull("Deferred tailer teardown must clear wire after owner exits", ((StoreTailer) tailer).privateWire());
        } finally {
            shutdownPool(pool);
        }
    }

    @Test
    public void tailerCloseInterruptedDuringActiveReadDefersTeardownUntilOwnerFinishes() throws Exception {
        expectException("Interrupted while waiting for ");
        final File dir = getTmpDir();
        try (SingleChronicleQueue setup = open(dir, 2_000L);
             ExcerptAppender writer = setup.createAppender()) {
            writer.writeText("msg-interrupt-1");
            writer.writeText("msg-interrupt-2");
        }

        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try (SingleChronicleQueue queue = open(dir, 2_000L)) {
            final ExcerptTailer tailer = queue.createTailer("interrupt-read");
            tailer.singleThreadedCheckDisabled(true);

            final CountDownLatch readerInsideDocument = new CountDownLatch(1);
            final CountDownLatch allowReaderFinish = new CountDownLatch(1);

            final Future<String> readerFuture = pool.submit(() -> {
                try (DocumentContext dc = tailer.readingDocument()) {
                    assertTrue(dc.isPresent());
                    readerInsideDocument.countDown();
                    assertTrue(allowReaderFinish.await(5, TimeUnit.SECONDS));
                    return dc.wire().getValueIn().text();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            assertTrue(readerInsideDocument.await(5, TimeUnit.SECONDS));

            final AtomicBoolean interruptPreserved = new AtomicBoolean(false);
            final Future<?> closerFuture = pool.submit(() -> {
                Thread.currentThread().interrupt();
                try {
                    tailer.close();
                    interruptPreserved.set(Thread.currentThread().isInterrupted());
                } finally {
                    Thread.interrupted();
                }
            });

            try {
                closerFuture.get(5, TimeUnit.SECONDS);
                assertTrue("Interrupt flag must be preserved after interrupted close", interruptPreserved.get());
                assertTrue(tailer.isClosed());
            } finally {
                allowReaderFinish.countDown();
            }

            assertEquals("msg-interrupt-1", readerFuture.get(5, TimeUnit.SECONDS));
            assertNull("Deferred tailer teardown must release wire once owner exits", ((StoreTailer) tailer).privateWire());

            try (ExcerptTailer resumed = queue.createTailer("interrupt-read")) {
                assertEquals("msg-interrupt-2", resumed.readText());
                assertNull(resumed.readText());
            }
        } finally {
            shutdownPool(pool);
        }
    }

    @Test
    public void tailerCloseTimeoutDuringActiveReadDefersTeardownUntilOwnerFinishes() throws Exception {
        expectException("Timed out after ");
        final File dir = getTmpDir();
        try (SingleChronicleQueue setup = open(dir, 150L);
             ExcerptAppender writer = setup.createAppender()) {
            writer.writeText("msg-timeout-1");
            writer.writeText("msg-timeout-2");
        }

        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try (SingleChronicleQueue queue = open(dir, 150L)) {
            final ExcerptTailer tailer = queue.createTailer("timeout-read");
            tailer.singleThreadedCheckDisabled(true);

            final CountDownLatch readerInsideDocument = new CountDownLatch(1);
            final CountDownLatch allowReaderFinish = new CountDownLatch(1);

            final Future<String> readerFuture = pool.submit(() -> {
                try (DocumentContext dc = tailer.readingDocument()) {
                    assertTrue(dc.isPresent());
                    readerInsideDocument.countDown();
                    assertTrue(allowReaderFinish.await(5, TimeUnit.SECONDS));
                    return dc.wire().getValueIn().text();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            assertTrue(readerInsideDocument.await(5, TimeUnit.SECONDS));

            final Future<?> closerFuture = pool.submit(tailer::close);
            try {
                closerFuture.get(5, TimeUnit.SECONDS);
                assertTrue(tailer.isClosed());
            } finally {
                allowReaderFinish.countDown();
            }

            assertEquals("msg-timeout-1", readerFuture.get(5, TimeUnit.SECONDS));
            assertNull("Deferred tailer teardown must release wire once owner exits", ((StoreTailer) tailer).privateWire());

            try (ExcerptTailer resumed = queue.createTailer("timeout-read")) {
                assertEquals("msg-timeout-2", resumed.readText());
                assertNull(resumed.readText());
            }
        } finally {
            shutdownPool(pool);
        }
    }

    @Test
    public void appenderCloseInterruptedDuringActiveWriteDefersTeardownUntilOwnerCommits() throws Exception {
        expectException("Interrupted while waiting for ");
        final File dir = getTmpDir();
        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try (SingleChronicleQueue queue = open(dir, 2_000L)) {
            final ExcerptAppender appender = queue.createAppender();
            appender.singleThreadedCheckDisabled(true);

            final CountDownLatch writerInsideDocument = new CountDownLatch(1);
            final CountDownLatch allowWriterFinish = new CountDownLatch(1);

            final Future<?> writerFuture = pool.submit(() -> {
                try (DocumentContext dc = appender.writingDocument()) {
                    writerInsideDocument.countDown();
                    assertTrue(allowWriterFinish.await(5, TimeUnit.SECONDS));
                    dc.wire().getValueOut().text("committed-after-interrupt");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            assertTrue(writerInsideDocument.await(5, TimeUnit.SECONDS));

            final AtomicBoolean interruptPreserved = new AtomicBoolean(false);
            final Future<?> closerFuture = pool.submit(() -> {
                Thread.currentThread().interrupt();
                try {
                    appender.close();
                    interruptPreserved.set(Thread.currentThread().isInterrupted());
                } finally {
                    Thread.interrupted();
                }
            });

            try {
                closerFuture.get(5, TimeUnit.SECONDS);
                assertTrue("Interrupt flag must be preserved after interrupted close", interruptPreserved.get());
                assertTrue(appender.isClosed());
            } finally {
                allowWriterFinish.countDown();
            }

            writerFuture.get(5, TimeUnit.SECONDS);

            try (ExcerptAppender nextWriter = queue.createAppender();
                 ExcerptTailer tailer = queue.createTailer()) {
                nextWriter.writeText("after-interrupt-commit");
                assertEquals("committed-after-interrupt", tailer.readText());
                assertEquals("after-interrupt-commit", tailer.readText());
                assertNull(tailer.readText());
            }
        } finally {
            shutdownPool(pool);
        }
    }

    @Test
    public void appenderCloseTimeoutDuringActiveWriteDefersTeardownUntilOwnerCommits() throws Exception {
        expectException("Timed out after ");
        final File dir = getTmpDir();
        final ExecutorService pool = Executors.newFixedThreadPool(2);
        try (SingleChronicleQueue queue = open(dir, 150L)) {
            final ExcerptAppender appender = queue.createAppender();
            appender.singleThreadedCheckDisabled(true);

            final CountDownLatch writerInsideDocument = new CountDownLatch(1);
            final CountDownLatch allowWriterFinish = new CountDownLatch(1);

            final Future<?> writerFuture = pool.submit(() -> {
                try (DocumentContext dc = appender.writingDocument()) {
                    writerInsideDocument.countDown();
                    assertTrue(allowWriterFinish.await(5, TimeUnit.SECONDS));
                    dc.wire().getValueOut().text("committed-after-timeout");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            assertTrue(writerInsideDocument.await(5, TimeUnit.SECONDS));

            final Future<?> closerFuture = pool.submit(appender::close);
            try {
                closerFuture.get(5, TimeUnit.SECONDS);
                assertTrue(appender.isClosed());
            } finally {
                allowWriterFinish.countDown();
            }

            writerFuture.get(5, TimeUnit.SECONDS);

            try (ExcerptAppender nextWriter = queue.createAppender();
                 ExcerptTailer tailer = queue.createTailer()) {
                nextWriter.writeText("after-timeout-commit");
                assertEquals("committed-after-timeout", tailer.readText());
                assertEquals("after-timeout-commit", tailer.readText());
                assertNull(tailer.readText());
            }
        } finally {
            shutdownPool(pool);
        }
    }

    @Test
    public void queueCloseInterruptedDuringActiveReadAndWriteDefersTeardownUntilOwnersFinish() throws Exception {
        expectException("Interrupted while waiting for ");
        final File dir = getTmpDir();
        try (SingleChronicleQueue setup = open(dir, 2_000L);
             ExcerptAppender writer = setup.createAppender()) {
            writer.writeText("seed-1");
        }

        final ExecutorService pool = Executors.newFixedThreadPool(3);
        try {
            final SingleChronicleQueue queue = open(dir, 2_000L);
            final ExcerptTailer reader = queue.createTailer("queue-interrupt");
            final ExcerptAppender writer = queue.createAppender();
            reader.singleThreadedCheckDisabled(true);
            writer.singleThreadedCheckDisabled(true);

            final CountDownLatch ownersInside = new CountDownLatch(2);
            final CountDownLatch allowOwnersFinish = new CountDownLatch(1);

            final Future<String> readerFuture = pool.submit(() -> {
                try (DocumentContext dc = reader.readingDocument()) {
                    assertTrue(dc.isPresent());
                    ownersInside.countDown();
                    assertTrue(allowOwnersFinish.await(5, TimeUnit.SECONDS));
                    return dc.wire().getValueIn().text();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            final Future<?> writerFuture = pool.submit(() -> {
                try (DocumentContext dc = writer.writingDocument()) {
                    ownersInside.countDown();
                    assertTrue(allowOwnersFinish.await(5, TimeUnit.SECONDS));
                    dc.wire().getValueOut().text("written-after-queue-interrupt");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
            });

            assertTrue(ownersInside.await(5, TimeUnit.SECONDS));

            final AtomicBoolean interruptPreserved = new AtomicBoolean(false);
            final Future<?> closerFuture = pool.submit(() -> {
                Thread.currentThread().interrupt();
                try {
                    queue.close();
                    interruptPreserved.set(Thread.currentThread().isInterrupted());
                } finally {
                    Thread.interrupted();
                }
            });

            try {
                closerFuture.get(5, TimeUnit.SECONDS);
                assertTrue("Interrupt flag must be preserved after interrupted queue close", interruptPreserved.get());
                assertTrue(queue.isClosed());
            } finally {
                allowOwnersFinish.countDown();
            }

            assertEquals("seed-1", readerFuture.get(5, TimeUnit.SECONDS));
            writerFuture.get(5, TimeUnit.SECONDS);
            assertTrue("Deferred queue close must close tailer once all owners exit", reader.isClosed());
            assertTrue("Deferred queue close must close appender once all owners exit", writer.isClosed());

            try (SingleChronicleQueue reopened = open(dir, 2_000L);
                 ExcerptAppender nextWriter = reopened.createAppender();
                 ExcerptTailer resumed = reopened.createTailer("queue-interrupt")) {
                nextWriter.writeText("post-reopen");
                assertEquals("written-after-queue-interrupt", resumed.readText());
                assertEquals("post-reopen", resumed.readText());
                assertNull(resumed.readText());
            }
        } finally {
            shutdownPool(pool);
        }
    }

    @Test
    public void concurrentQueueCloseDuringEmptyPollLoopTerminatesCleanlyWithClosedException() throws Exception {
        final File dir = getTmpDir();
        try (SingleChronicleQueue setup = open(dir, 1_500L);
             ExcerptAppender writer = setup.createAppender()) {
            writer.writeText("seed");
        }

        final ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            for (int iter = 0; iter < 20; iter++) {
                final SingleChronicleQueue queue = open(dir, 1_500L);
                final ExcerptTailer tailer = queue.createTailer();
                tailer.singleThreadedCheckDisabled(true);
                assertEquals("seed", tailer.readText());

                final CountDownLatch pollingStarted = new CountDownLatch(1);
                final Future<?> poller = pool.submit(() -> {
                    for (int i = 0; ; i++) {
                        if (i == 64) {
                            pollingStarted.countDown();
                        }
                        try (DocumentContext dc = tailer.readingDocument()) {
                            assertFalse(dc.isPresent());
                        } catch (ClosedIllegalStateException expected) {
                            pollingStarted.countDown();
                            return;
                        }
                    }
                });

                assertTrue(pollingStarted.await(5, TimeUnit.SECONDS));
                queue.close();
                poller.get(5, TimeUnit.SECONDS);
            }
        } finally {
            shutdownPool(pool);
        }
    }

    private static SingleChronicleQueue open(final File dir, final long timeoutMS) {
        return SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(RollCycles.FAST_DAILY)
                .testBlockSize()
                .timeoutMS(timeoutMS)
                .build();
    }

    private static void awaitTrue(final java.util.function.BooleanSupplier condition, final long timeoutMs) throws InterruptedException {
        final long deadlineNs = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadlineNs)
                fail("Condition was not met within " + timeoutMs + " ms");
            Thread.sleep(5L);
        }
    }

    private static void shutdownPool(final ExecutorService pool) throws InterruptedException {
        pool.shutdownNow();
        assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
    }
}
