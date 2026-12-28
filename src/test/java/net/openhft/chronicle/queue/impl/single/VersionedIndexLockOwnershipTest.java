/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.single.namedtailer.IndexUpdaterFactory.VersionedIndexUpdater;
import net.openhft.chronicle.wire.UnrecoverableTimeoutException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;

import static org.junit.jupiter.api.Assertions.*;

public class VersionedIndexLockOwnershipTest extends QueueTestCommon {
    @TempDir
    File directory;

    @BeforeEach
    void trackQueueResources() {
        enableReferenceTracing();
        recordExceptions();
    }

    @AfterEach
    void verifyQueueResources() {
        afterChecks();
    }

    @Test
    public void unsuccessfulUpdateLeavesTheOwnersLockHeld() throws Exception {
        String id = "replication-reader";
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.single(directory)
                .timeoutMS(30).testBlockSize().build()) {
            LongValue version = queue.indexVersionForId(id);
            try (VersionedIndexUpdater updater = new VersionedIndexUpdater(id, queue, queue.indexForId(id), version);
                 TableStoreWriteLock owner = queue.versionIndexLockForId(id)) {
                long previousIndex = updater.index().getVolatileValue();
                long previousVersion = version.getVolatileValue();
                owner.lock();
                try {
                    // The default force-unlock policy preserves the lock of a live process.
                    assertThrows(UnrecoverableTimeoutException.class, () -> updater.update(42));
                    assertTrue(owner.locked());
                    assertEquals(previousIndex, updater.index().getVolatileValue());
                    assertEquals(previousVersion, version.getVolatileValue());
                } finally {
                    if (owner.locked())
                        owner.unlock();
                }
                updater.update(42);
                assertEquals(42, updater.index().getVolatileValue());
                assertEquals(previousVersion + 1, version.getVolatileValue());
                assertFalse(owner.locked());
            }
        }
    }
}
