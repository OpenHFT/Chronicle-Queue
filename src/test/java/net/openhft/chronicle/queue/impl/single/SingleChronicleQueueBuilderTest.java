/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.core.scoped.ScopedResource;
import net.openhft.chronicle.queue.BufferMode;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.RollCycle;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import net.openhft.chronicle.wire.DocumentContext;
import net.openhft.chronicle.wire.Marshallable;
import net.openhft.chronicle.wire.Wire;
import net.openhft.chronicle.wire.Wires;
import net.openhft.chronicle.wire.WireType;
import org.junit.AfterClass;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;

import static net.openhft.chronicle.queue.rollcycles.LegacyRollCycles.HOURLY;
import static org.junit.Assert.*;
import static org.junit.Assume.assumeFalse;

public class SingleChronicleQueueBuilderTest extends QueueTestCommon {
    private static final String TEST_QUEUE_FILE = "src/test/resources/tr2/20170320.cq4";
    private static final String BASE_PATH = OS.getTarget() + "/singleChronicleQueueBuilderTest";

    @AfterClass
    public static void afterClass() {
        IOTools.deleteDirWithFiles(BASE_PATH, 2);
    }

    @Test
    public void asynchronousModesIncludeBothBufferImplementations() {
        assertFalse(BufferMode.None.isAsynchronous());
        assertFalse(BufferMode.Copy.isAsynchronous());
        assertTrue(BufferMode.Asynchronous.isAsynchronous());
        assertTrue(BufferMode.AsynchronousExchanger.isAsynchronous());
    }

    @Test
    public void exchangerWritesRejectBufferedReads() {
        for (BufferMode readMode : new BufferMode[]{BufferMode.Copy, BufferMode.Asynchronous}) {
            SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(getTmpDir())
                    .writeBufferMode(BufferMode.AsynchronousExchanger).readBufferMode(readMode);
            assertThrows(IllegalArgumentException.class, builder::build);
        }
    }

    @Test
    public void exchangerWritesRejectCustomCodingBeforeCreatingCodecs() {
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(getTmpDir())
                .writeBufferMode(BufferMode.AsynchronousExchanger)
                .codingSuppliers(() -> {
                    throw new AssertionError("Encoder must not be created for an invalid configuration");
                }, () -> {
                    throw new AssertionError("Decoder must not be created for an invalid configuration");
                });
        assertThrows(IllegalArgumentException.class, builder::build);
    }

    @Test
    public void exchangerWritesRequireEnterpriseSupport() {
        assumeFalse(SingleChronicleQueueBuilder.areEnterpriseFeaturesAvailable());
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(getTmpDir())
                .writeBufferMode(BufferMode.AsynchronousExchanger);
        IllegalStateException failure = assertThrows(IllegalStateException.class, builder::build);
        assertEquals("AsynchronousExchanger requires Chronicle Queue Enterprise and Chronicle Ring",
                failure.getMessage());
    }

    @Test
    public void rejectsExchangerReadsForEveryWriteMode() {
        for (BufferMode writeMode : BufferMode.values()) {
            SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(BASE_PATH)
                    .writeBufferMode(writeMode).readBufferMode(BufferMode.AsynchronousExchanger);
            assertThrows(IllegalArgumentException.class, builder::build);
        }
    }

    @Test
    public void shouldDetermineQueueDirectoryFromQueueFile() throws IOException {
        ignoreException("reading control code as text");
        ignoreException("Unable to copy TimedStoreRecovery safely");
        expectException("Queues should be configured with the queue directory, not a specific filename");
        ignoreException("Metadata file not found in readOnly mode");
        expectException("Unexpected field lastAcknowledgedIndexReplicated");

        final Path path = Paths.get(TEST_QUEUE_FILE);
        final Path metadata = Paths.get(path.getParent().toString(), "metadata.cq4t");
        if (metadata.toFile().exists())
            Files.delete(metadata);

        try (final ChronicleQueue queue =
                     ChronicleQueue.singleBuilder(path)
                             .testBlockSize()
                             .readOnly(true)
                             .build();
             final ExcerptTailer tailer = queue.createTailer();
             final DocumentContext dc = tailer.readingDocument()) {
//            System.out.println(queue.dump());
            assertFalse(dc.isPresent());

        } finally {
            IOTools.deleteDirWithFiles(path.toFile(), 20);
        }
        assertTrue(new File(TEST_QUEUE_FILE).length() < (1 << 20));
    }

    @Test
    public void shouldDetermineQueueDirectoryFromBareQueueFilename() throws IOException {
        expectException("Queues should be configured with the queue directory, not a specific filename");
        Path created = Files.createTempFile(Paths.get("."), "queue-parent-", SingleChronicleQueue.SUFFIX);
        try {
            File queueFile = created.getFileName().toFile();
            assertNull(queueFile.getParentFile());
            SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(queueFile);
            assertNotNull("A bare queue filename must resolve to the current directory", builder.path());
            assertEquals(new File(".").getCanonicalFile(), builder.path().getCanonicalFile());
        } finally {
            Files.delete(created);
        }
    }

    @Test
    public void shouldThrowExceptionIfQueuePathIsFileWithIncorrectExtension() throws IOException {
        final File tempFile = File.createTempFile(SingleChronicleQueueBuilderTest.class.getSimpleName(), ".txt");
        tempFile.deleteOnExit();
        assertThrows("A queue path naming a file with a non-queue extension must be rejected",
                IllegalArgumentException.class, () -> SingleChronicleQueueBuilder.binary(tempFile));
    }

    @Test
    public void setAllNullFields() {
        SingleChronicleQueueBuilder b1 = SingleChronicleQueueBuilder.builder();
        SingleChronicleQueueBuilder b2 = SingleChronicleQueueBuilder.builder();
        b1.blockSize(1234567);
        b2.bufferCapacity(98765);
        b2.setAllNullFields(b1);
        assertEquals(1234567, b2.blockSize());
        assertEquals(98765, b2.bufferCapacity());
    }

    @Test
    public void setAllNullFieldsShouldFailWithDifferentHierarchy() {
        OneExtendedBuilder b1 = new OneExtendedBuilder();
        OtherExtendedBuilder b2 = new OtherExtendedBuilder();
        b2.bufferCapacity(98765);
        b1.blockSize(1234567);
        assertThrows("Copying builder fields between different subclass hierarchies must be rejected",
                IllegalArgumentException.class, () -> b2.setAllNullFields(b1));
    }

    static class OneExtendedBuilder extends SingleChronicleQueueBuilder {
    }

    static class OtherExtendedBuilder extends SingleChronicleQueueBuilder {
    }

    @Test
    public void testReadMarshallable() {
        expectException("Overriding roll epoch from existing metadata");
        final String tmpDir = getTmpDir().toString();
        SingleChronicleQueueBuilder builder = Marshallable.fromString("!net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder {\n" +
                "  writeBufferMode: None,\n" +
                "  readBufferMode: None,\n" +
                "  wireType: BINARY_LIGHT,\n" +
                "  path: " + tmpDir + ",\n" +
                "  rollCycle: !net.openhft.chronicle.queue.rollcycles.LegacyRollCycles DAILY,\n" +
                "  timeProvider: !net.openhft.chronicle.core.time.SystemTimeProvider INSTANCE,\n" +
                "  rollTime: 17:02,\n" +
                "  rollTimeZone: !java.time.ZoneRegion {\n" +
                "    id: UTC\n" +
                "  }," +
                "}\n");
        builder.build().close();
        assertEquals(61320000, builder.epoch());

        SingleChronicleQueueBuilder builder2 = Marshallable.fromString(builder.toString());
        builder2.build().close();
        assertEquals(61320000, builder2.epoch());
    }

    @Test
    public void testWriteMarshallableBinary() {
        final SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.single(BASE_PATH).rollCycle(HOURLY);

        builder.build().close();
        try (final ScopedResource<Wire> wireTl = Wires.acquireBinaryWireScoped()) {
            Wire wire = wireTl.get();
            wire.usePadding(true);
            wire.write().typedMarshallable(builder);

            SingleChronicleQueueBuilder builder2 = wire.read().typedMarshallable();
            assertEquals(builder, builder2);
            builder2.build().close();
        }
    }

    @Test
    public void testWriteMarshallable() {
        final SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.single(BASE_PATH).rollCycle(HOURLY);

        builder.build().close();
        String val = Marshallable.$toString(builder);

        SingleChronicleQueueBuilder builder2 = Marshallable.fromString(val);
        assertEquals(builder, builder2);
        builder2.build().close();
    }

    @Test
    public void tryOverrideSourceId() {
        expectException("Overriding sourceId from existing metadata");

        final File tmpDir = getTmpDir();
        final int firstSourceId = 1;
        try (ChronicleQueue queue = SingleChronicleQueueBuilder.single(tmpDir).sourceId(firstSourceId).build()) {
            assertNotNull(queue);
            // just create the queue
        }
        try (ChronicleQueue q = SingleChronicleQueueBuilder.single(tmpDir).sourceId(firstSourceId + 1).build()) {
            assertEquals(firstSourceId, q.sourceId());
        }
    }

    @Test
    public void buildWillNotSetCreateAppenderConditionWhenQueueIsReadOnly() {
        assumeFalse(OS.isWindows());

        final File tmpDir = getTmpDir();
        try (ChronicleQueue queue = SingleChronicleQueueBuilder.single(tmpDir).build()) {
            assertNotNull(queue);
            // just create the queue
        }

        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.single(tmpDir)
                .createAppenderConditionCreator(q -> {
                    fail("This should never be called");
                    return null;
                })
                .readOnly(true)
                .build()) {
            assertNotNull(queue);
            // This will throw if we attempt to create the createAppender condition
        }
    }

    /**
     * Ensure that drainer priority is set to default value on constructing a SingleChronicleQueueBuilder
     */
    @Test
    public void drainerPriorityIsSetByDefault() {
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.single();
        assertNotNull(builder.drainerPriority()); // priority may change from CONCURRENT in future
    }

    @Test
    public void builderAppliesCoreOverridesForLoggerConfigs() {
        final File tmpDir = getTmpDir();
        final int blockSize = 512 << 10;
        final long requestedBufferCapacity = 64 << 10;
        final RollCycle rollCycle = TestRollCycles.TEST_SECONDLY;
        final int sourceId = 7;
        final WireType wireType = WireType.BINARY_LIGHT;
        final List<String> messages = Arrays.asList("first log entry", "second log entry");

        final SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.single(tmpDir)
                .blockSize(blockSize)
                .bufferCapacity(requestedBufferCapacity)
                .rollCycle(rollCycle)
                .sourceId(sourceId)
                .wireType(wireType);
        final long expectedBlockSize = builder.blockSize();
        final long expectedBufferCapacity = builder.bufferCapacity();

        try (SingleChronicleQueue queue = builder.build()) {
            assertQueueOverrides(queue, expectedBlockSize, expectedBufferCapacity, rollCycle, wireType, sourceId);

            try (ExcerptAppender appender = queue.acquireAppender()) {
                messages.forEach(appender::writeText);
            }

            try (ExcerptTailer tailer = queue.createTailer()) {
                for (String expected : messages) {
                    assertEquals(expected, tailer.readText());
                }
            }
        }

        try (SingleChronicleQueue reopened = SingleChronicleQueueBuilder.single(tmpDir)
                .wireType(wireType)
                .sourceId(sourceId)
                .rollCycle(rollCycle)
                .build();
             ExcerptTailer tailer = reopened.createTailer()) {
            assertEquals("Roll cycle should be read from metadata", rollCycle, reopened.rollCycle());
            assertEquals("SourceId should be read from metadata", sourceId, reopened.sourceId());

            for (String expected : messages) {
                assertEquals(expected, tailer.readText());
            }
        } finally {
            IOTools.deleteDirWithFiles(tmpDir);
        }
    }

    private static void assertQueueOverrides(SingleChronicleQueue queue,
                                             long expectedBlockSize,
                                             long expectedBufferCapacity,
                                             RollCycle expectedRollCycle,
                                             WireType expectedWireType,
                                             int expectedSourceId) {
        assertEquals(expectedBlockSize, queue.blockSize());
        assertEquals(expectedBufferCapacity, queue.bufferCapacity());
        assertEquals(expectedRollCycle, queue.rollCycle());
        assertEquals(expectedWireType, queue.wireType());
        assertEquals(expectedSourceId, queue.sourceId());
    }
}
