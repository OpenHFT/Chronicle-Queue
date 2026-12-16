/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.internal.writer;

import net.openhft.chronicle.bytes.MethodReader;
import net.openhft.chronicle.core.io.IOTools;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.wire.SelfDescribingMarshallable;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class ChronicleWriterTest extends QueueTestCommon {
    private static final String METHOD_NAME = "doit";
    private final String cw1;
    private final String cw2;
    private final String cw3;
    private final File dir;

    public ChronicleWriterTest() throws FileNotFoundException {
        cw1 = IOTools.urlFor(this.getClass().getClassLoader(), "chronicle-writer1.yaml").getPath();
        cw2 = IOTools.urlFor(this.getClass().getClassLoader(), "chronicle-writer2.yaml").getPath();
        cw3 = IOTools.urlFor(this.getClass().getClassLoader(), "chronicle-writer3.yaml").getPath();
        dir = IOTools.createTempFile(this.getClass().getSimpleName());
    }

    @Test(timeout = 5000)
    public void testWireMarshallingMapAndDTO() throws IOException {
        ChronicleWriter chronicleWriter = chronicleWriter(null, cw1, cw2);
        chronicleWriter.execute();

        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(dir).build()) {
            List<DTO> received = new ArrayList<>();
            @NotNull MethodReader mr = queue.createTailer().methodReader((MyInterface) dto -> received.add(dto.deepCopy()));
            Assert.assertTrue(mr.readOne());
            Assert.assertTrue(mr.readOne());
            Assert.assertFalse(mr.readOne());
            Assert.assertEquals(Arrays.asList(dto(new DTO(), 19, "Henry"), dto(new DTO(), 42, "Percy")), received);
        } finally {
            IOTools.deleteDirWithFiles(dir);
        }
    }

    @Test(timeout = 5000)
    public void testWireMarshallingWithInterface() throws IOException {
        ChronicleWriter chronicleWriter = chronicleWriter(MyInterface.class.getTypeName(), cw2);
        chronicleWriter.execute();

        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(dir).build()) {
            List<DTO> received = new ArrayList<>();
            @NotNull MethodReader mr = queue.createTailer().methodReader((MyInterface) dto -> received.add(dto.deepCopy()));
            Assert.assertTrue(mr.readOne());
            Assert.assertFalse(mr.readOne());
            Assert.assertEquals(Collections.singletonList(dto(new DTO(), 42, "Percy")), received);
        } finally {
            IOTools.deleteDirWithFiles(dir);
        }
    }

    @Test(timeout = 30_000)
    public void testBytesMarshallingWithInterface() throws IOException {
        ChronicleWriter chronicleWriter = chronicleWriter(MyInterface2.class.getTypeName(), cw3);
        chronicleWriter.execute();

        try (ChronicleQueue queue = ChronicleQueue.singleBuilder(dir).build()) {
            List<DTO> received = new ArrayList<>();
            @NotNull MethodReader mr = queue.createTailer().methodReader((MyInterface2) dto -> received.add(dto.deepCopy()));
            Assert.assertTrue(mr.readOne());
            Assert.assertFalse(mr.readOne());
            Assert.assertEquals(Collections.singletonList(dto(new DTO2(), 42, "Percy")), received);
        } finally {
            IOTools.deleteDirWithFiles(dir);
        }
    }

    // Compare the messages as objects: their text form lists the fields in the order reflection reports them,
    // which the JVM does not guarantee
    private static <T extends DTO> T dto(T dto, int age, String name) {
        final DTO fields = dto;
        fields.age = age;
        fields.name = name;
        return dto;
    }

    private ChronicleWriter chronicleWriter(String interfaceName, String... files) {
        ChronicleWriter chronicleWriter = new ChronicleWriter().
                withBasePath(dir.toPath()).
                withMethodName(METHOD_NAME).
                withFiles(Arrays.asList(files));
        if (interfaceName != null)
            chronicleWriter.asMethodWriter(interfaceName);
        return chronicleWriter;
    }

    public interface MyInterface {
        void doit(DTO dto);
    }

    public interface MyInterface2 {
        void doit(DTO2 dto);
    }

    public static class DTO extends SelfDescribingMarshallable {
        private int age;
        private String name;
    }

    public static class DTO2 extends DTO {
        @Override
        public boolean usesSelfDescribingMessage() {
            return false;
        }
    }
}
