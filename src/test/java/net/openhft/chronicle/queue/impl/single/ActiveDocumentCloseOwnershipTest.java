/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.internal.reader.ReaderProcessOutput;
import net.openhft.chronicle.testframework.process.JavaProcessBuilder;
import org.junit.Test;
import org.junit.runner.JUnitCore;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class ActiveDocumentCloseOwnershipTest extends QueueTestCommon {
    private static final String PROPERTY = "chronicle.queue.drainActiveDocuments";

    @Test
    public void ownershipIsAllocatedOnlyWhenRequested() {
        boolean enabled = Jvm.getBoolean(PROPERTY);
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(getTmpDir()).testBlockSize().build();
             StoreAppender writer = (StoreAppender) queue.createAppender();
             StoreTailer reader = (StoreTailer) queue.createTailer()) {
            assertEquals(enabled, writer.ownership != null);
            assertEquals(enabled, reader.ownership != null);
            writer.writeText("test");
            assertEquals("test", reader.readText());
            assertNull(reader.readText());
        }
    }

    @Test
    public void closeRacesWithOwnershipEnabled() throws Exception {
        // Surefire reuses JVMs. Set the flag before the child loads any queue classes.
        Process child = JavaProcessBuilder.create(JUnitCore.class)
                .withJvmArguments("-ea", "-D" + PROPERTY + "=true")
                .withProgramArguments(ActiveDocumentCloseOwnershipCases.class.getName())
                .start();
        ReaderProcessOutput.read(child, "Active document close tests", 90, TimeUnit.SECONDS);
    }
}
