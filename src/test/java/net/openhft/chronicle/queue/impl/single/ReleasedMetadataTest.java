/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.impl.table.CorruptTableStoreException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.function.UnaryOperator;

import static org.junit.Assert.*;

/** Opens metadata written by released versions, intact and with a damaged first header. */
@RunWith(Parameterized.class)
public class ReleasedMetadataTest extends QueueTestCommon {
    private static final long READER_INDEX = RollCycles.FAST_HOURLY.toIndex(499417, 2);

    private final String release;

    public ReleasedMetadataTest(String release) {
        this.release = release;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> releases() {
        return Arrays.asList(new Object[][]{{"5.26.11"}, {"2026.9"}});
    }

    @Test
    public void opensForWriting() throws IOException {
        assertOpens(copy(), false);
    }

    @Test
    public void opensReadOnlyWithoutChangingTheFile() throws IOException {
        final Path metadata = copy();
        final byte[] before = Files.readAllBytes(metadata);
        assertOpens(metadata, true);
        assertArrayEquals(before, Files.readAllBytes(metadata));
    }

    @Test
    public void rejectsAHeaderThatIsOneByteTooLong() throws IOException {
        assertCorrupt(b -> (byte) (b + 1));
    }

    @Test
    public void rejectsAHeaderWithAZeroLowLengthByte() throws IOException {
        assertCorrupt(b -> (byte) 0);
    }

    private void assertOpens(Path metadata, boolean readOnly) {
        // The builder asks for no source, so the queue reports that it took the one the release stored.
        expectException("Overriding sourceId from existing metadata, was 0, overriding to 7");
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(metadata.getParent())
                .testBlockSize().readOnly(readOnly).build();
             LongValue reader = queue.indexForId("reader")) {
            assertEquals(RollCycles.FAST_HOURLY, queue.rollCycle());
            assertEquals(7, queue.sourceId());
            assertEquals(READER_INDEX, reader.getVolatileValue());
        }
    }

    private void assertCorrupt(UnaryOperator<Byte> damage) throws IOException {
        final Path metadata = copy();
        final byte[] bytes = Files.readAllBytes(metadata);
        bytes[0] = damage.apply(bytes[0]);
        Files.write(metadata, bytes);

        assertThrows(CorruptTableStoreException.class, () -> SingleChronicleQueueBuilder.binary(metadata.getParent())
                .testBlockSize().build().close());
        assertArrayEquals(bytes, Files.readAllBytes(metadata));
    }

    private Path copy() throws IOException {
        final File directory = getTmpDir();
        assertTrue(directory.mkdirs() || directory.isDirectory());
        final Path metadata = directory.toPath().resolve("metadata.cq4t");
        try (InputStream in = getClass().getResourceAsStream("/released-metadata/" + release + "/metadata.cq4t")) {
            assertNotNull(in);
            Files.copy(in, metadata);
        }
        return metadata;
    }
}
