/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.namedtailer;

import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueue;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import net.openhft.chronicle.queue.impl.single.TableStoreWriteLock;
import net.openhft.chronicle.queue.impl.single.namedtailer.IndexUpdater;
import net.openhft.chronicle.queue.impl.single.namedtailer.IndexUpdaterFactory;
import org.junit.Test;

import java.io.File;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

public class ReplicatedIndexLockTest extends QueueTestCommon {
    private static final String NAME = "replicated:orders";

    @Test(timeout = 10000)
    public void interruptedWaiterMustNotReleaseAnotherThreadsLock() throws Exception {
        File dir = getTmpDir();
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
             TableStoreWriteLock owner = queue.versionIndexLockForId(NAME);
             IndexUpdater updater = IndexUpdaterFactory.createIndexUpdater(NAME, queue);
             LongValue version = queue.indexVersionForId(NAME)) {
            updater.update(42);
            long published = version.getVolatileValue();
            AtomicReference<Throwable> refused = new AtomicReference<>();
            Thread waiter = new Thread(() -> {
                Thread.currentThread().interrupt();
                try {
                    updater.update(43);
                } catch (Throwable e) {
                    refused.set(e);
                }
            });
            owner.lock();
            try {
                waiter.start();
                waiter.join(5000);
                assertFalse(waiter.isAlive());
                assertTrue(String.valueOf(refused.get()), refused.get() instanceof IllegalStateException);
                assertEquals(42, updater.index().getVolatileValue());
                assertEquals(published, version.getVolatileValue());
                assertTrue("interrupted waiter released the live owner", owner.locked());
            } finally {
                if (owner.locked()) owner.unlock();
            }
            updater.update(43);
            assertEquals(published + 1, version.getVolatileValue());
        } finally {
            IOTools.deleteDirWithFiles(dir);
        }
    }

    @Test
    public void versionOrdersForwardBackwardAndRepeatedPositionsAcrossReopen() throws Exception {
        File dir = getTmpDir();
        try {
            try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
                 IndexUpdater updater = IndexUpdaterFactory.createIndexUpdater(NAME, queue);
                 LongValue version = queue.indexVersionForId(NAME)) {
                long previous = version.getVolatileValue();
                for (long position : new long[]{42, 44, 43, 43}) {
                    updater.update(position);
                    assertEquals(position, updater.index().getVolatileValue());
                    assertEquals(++previous, version.getVolatileValue());
                }
            }
            try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir).build();
                 IndexUpdater updater = IndexUpdaterFactory.createIndexUpdater(NAME, queue);
                 LongValue version = queue.indexVersionForId(NAME)) {
                assertEquals(43, updater.index().getVolatileValue());
                assertEquals(3, version.getVolatileValue());
            }
        } finally {
            IOTools.deleteDirWithFiles(dir);
        }
    }
}
