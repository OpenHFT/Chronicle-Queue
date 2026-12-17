/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.MappedBytes;
import net.openhft.chronicle.core.io.AbstractCloseable;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.queue.ExcerptAppender;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;

public class QueueReleaseCompletionTest {
    @Rule
    public TemporaryFolder directory = new TemporaryFolder();

    @Test
    public void completionIncludesMetadataAndCannotBeFalsifiedByObserver() throws Exception {
        SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory.newFolder())
                .trackResourceRelease(true).build();
        MappedBytes heldMetadata = queue.metaStore().bytes();
        CompletableFuture<Void> observed = queue.releaseCompletion().toCompletableFuture();
        queue.releaseCompletion().toCompletableFuture().complete(null);
        try (ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("committed");
        }
        queue.close();
        assertFalse("Retained metadata must delay physical completion", observed.isDone());
        heldMetadata.releaseLast();
        observed.get(10, TimeUnit.SECONDS);
    }

    @Test
    public void anotherQueueInSameDirectoryDoesNotPreventOurRelease() throws Exception {
        java.io.File path = directory.newFolder();
        SingleChronicleQueue removed = SingleChronicleQueueBuilder.binary(path)
                .trackResourceRelease(true).build();
        try (SingleChronicleQueue surviving = SingleChronicleQueueBuilder.binary(path).build();
             ExcerptAppender writer = surviving.createAppender()) {
            try (ExcerptAppender oldWriter = removed.createAppender()) {
                oldWriter.writeText("before");
            }
            removed.close();
            removed.releaseCompletion().toCompletableFuture().get(10, TimeUnit.SECONDS);
            writer.writeText("after");
            try (net.openhft.chronicle.queue.ExcerptTailer reader = surviving.createTailer()) {
                assertEquals("before", reader.readText());
                assertEquals("after", reader.readText());
            }
        }
    }

    @Test
    public void failureOfAPrunedListenerSurvivesAndOtherListenersStillClose() throws Exception {
        SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory.newFolder())
                .trackResourceRelease(true).build();
        RuntimeException fault = new IllegalStateException("injected listener close failure");
        AbstractCloseable listener = new AbstractCloseable() {
            @Override protected boolean shouldPerformCloseInBackground() { return true; }
            @Override protected void performClose() { throw fault; }
        };
        queue.addCloseListener(listener);
        listener.close();
        BackgroundResourceReleaser.releasePendingResources();
        AtomicBoolean closed = new AtomicBoolean();
        queue.addCloseListener(new net.openhft.chronicle.core.io.Closeable() {
            @Override public void close() { closed.set(true); }
            @Override public boolean isClosed() { return closed.get(); }
        });
        queue.close();
        ExecutionException failure = assertThrows(ExecutionException.class,
                () -> queue.releaseCompletion().toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertSame(fault, failure.getCause());
        assertTrue(closed.get());
    }

    @Test
    public void rejectedChildCloseReportsTheCauseAndStillClosesItsSibling() throws Exception {
        SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory.newFolder())
                .trackResourceRelease(true).build();
        RuntimeException rejected = new IllegalStateException("child refused close");
        AbstractCloseable child = new AbstractCloseable() {
            @Override protected void assertCloseable() { throw rejected; }
            @Override protected void performClose() { fail("close should never start"); }
        };
        AtomicBoolean siblingClosed = new AtomicBoolean();
        queue.addCloseListener(child);
        queue.addCloseListener(new AbstractCloseable() {
            @Override protected void performClose() { siblingClosed.set(true); }
        });
        CompletableFuture<Void> result = queue.releaseCompletion().toCompletableFuture();
        queue.close();
        assertSame(rejected, assertThrows(ExecutionException.class,
                () -> result.get(3, TimeUnit.SECONDS)).getCause());
        assertTrue(siblingClosed.get());
    }

    @Test(expected = UnsupportedOperationException.class)
    public void legacyQueueDoesNotAdvertiseUntrackedCompletion() throws Exception {
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(directory.newFolder()).build()) {
            queue.releaseCompletion();
        }
    }
}
