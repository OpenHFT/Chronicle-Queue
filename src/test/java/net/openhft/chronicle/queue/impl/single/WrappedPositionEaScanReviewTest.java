/*
 * Copyright 2013-2026 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.rollcycles.SparseRollCycles;
import net.openhft.chronicle.wire.Wire;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Verifies tailer moveToEndForRead and unpositioned lastSequenceNumber lookup once a sparse roll
 * file exceeds the sequence tracker's low-bit position window (64 KiB on HUGE_DAILY_XSPARSE)
 * under -Dchronicle.ea=true.
 */
@ResourceLock(Resources.SYSTEM_PROPERTIES)
class WrappedPositionEaScanReviewTest extends QueueTestCommon {

    private static final String VERIFY_PROP = "chronicle.queue.verifyWritePosition";
    private final String prevVerify = System.getProperty(VERIFY_PROP);
    private final String prevEa = System.getProperty("chronicle.ea");

    @TempDir
    Path directory;

    @AfterEach
    void restoreProperties() {
        try {
            BackgroundResourceReleaser.releasePendingResources();
        } finally {
            restore(VERIFY_PROP, prevVerify);
            restore("chronicle.ea", prevEa);
        }
    }

    private static void restore(String key, String value) {
        if (value == null)
            System.clearProperty(key);
        else
            System.setProperty(key, value);
    }

    @Test
    void eaDefaultPast64KiBWindowPreservesMoveToEndFastPathAndBoundedIndexLookup() throws Exception {
        System.setProperty("chronicle.ea", "true");
        System.clearProperty(VERIFY_PROP);

        final int records = 300;
        final byte[] payload = new byte[256]; // 300 * ~264B > 65,535B (16-bit position window)

        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.builder()
                .path(directory.resolve("ea-default").toFile())
                .rollCycle(SparseRollCycles.HUGE_DAILY_XSPARSE)
                .indexSpacing(4)
                .timeProvider(new SetTimeProvider(1_700_000_000_000L))
                .testBlockSize()
                .build();
             StoreAppender appender = (StoreAppender) queue.createAppender();
             StoreTailer positioned = (StoreTailer) queue.createTailer();
             StoreTailer unpositioned = (StoreTailer) queue.createTailer()) {

            for (int i = 0; i < records; i++) {
                final int seq = i;
                appender.writeBytes(b -> {
                    b.writeInt(seq);
                    b.write(payload);
                });
            }

            SingleChronicleQueueStore store = appender.store;
            assertTrue(store.writePosition() > 65_535L,
                    "Fixture must exceed HUGE_DAILY_XSPARSE 16-bit tracker window");

            assertTrue(positioned.moveToIndex(queue.firstIndex()));
            assertNotNull(positioned.wireForIndex());
            assertNull(unpositioned.wireForIndex());

            Wire privateWire = positioned.privateWire();
            long endSequence = store.moveToEndForRead(privateWire);
            assertEquals(records, endSequence,
                    "moveToEndForRead returned -1 past 64 KiB under chronicle.ea=true instead of end sequence");

            assertEquals(records - 1, store.lastSequenceNumber(positioned));
            assertEquals(records - 1, store.lastSequenceNumber(unpositioned));
            try (ExcerptTailer fresh = queue.createTailer()) {
                assertEquals(records, fresh.excerptsInCycle(store.cycle()));
            }
        }
    }

    @Test
    void explicitFalseOverrideUnderEaRetainsTrackerFastPathPast64KiB() {
        System.setProperty("chronicle.ea", "true");
        System.setProperty(VERIFY_PROP, "false");

        final int records = 300;
        final byte[] payload = new byte[256];

        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.builder()
                .path(directory.resolve("ea-override-false").toFile())
                .rollCycle(SparseRollCycles.HUGE_DAILY_XSPARSE)
                .indexSpacing(4)
                .timeProvider(new SetTimeProvider(1_700_000_000_000L))
                .testBlockSize()
                .build();
             StoreAppender appender = (StoreAppender) queue.createAppender();
             StoreTailer tailer = (StoreTailer) queue.createTailer()) {

            for (int i = 0; i < records; i++) {
                appender.writeBytes(b -> b.write(payload));
            }
            assertTrue(appender.store.writePosition() > 65_535L);
            assertTrue(tailer.moveToIndex(queue.firstIndex()));
            assertEquals(records, appender.store.moveToEndForRead(tailer.privateWire()));
        }
    }
}
