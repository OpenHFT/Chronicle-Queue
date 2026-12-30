/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.core.OS;
import net.openhft.chronicle.core.onoes.ExceptionKey;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.QueueSystemProperties;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.rollcycles.TestRollCycles;
import net.openhft.chronicle.wire.Marshallable;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

/**
 * Verifies future-epoch open policy (read-only allowed, writable rejected by default unless
 * explicitly overridden) and {@code timeoutMS} validation for {@link SingleChronicleQueueBuilder}.
 */
public class SingleChronicleQueueFutureEpochGuardTest extends QueueTestCommon {

    private static final String ALLOW_FUTURE_EPOCH_PROP = "chronicle.queue.allowFutureEpoch";
    private static final long NOW = TimeUnit.DAYS.toMillis(20_000) + TimeUnit.HOURS.toMillis(5);
    private static final long DAY = TimeUnit.DAYS.toMillis(1);

    private String savedAllowFutureEpoch;

    private static SingleChronicleQueueBuilder setAllowFutureEpoch(SingleChronicleQueueBuilder builder, boolean allow) {
        try {
            Method m = SingleChronicleQueueBuilder.class.getMethod("allowFutureEpoch", boolean.class);
            return (SingleChronicleQueueBuilder) m.invoke(builder, allow);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException)
                throw (RuntimeException) e.getCause();
            throw new AssertionError(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Missing allowFutureEpoch(boolean) API", e);
        }
    }

    private static String allowFutureEpochPropertyConstant() {
        try {
            Field f = QueueSystemProperties.class.getField("ALLOW_FUTURE_EPOCH_PROPERTY");
            return (String) f.get(null);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Missing QueueSystemProperties.ALLOW_FUTURE_EPOCH_PROPERTY", e);
        }
    }

    @Before
    public void saveSystemProperty() {
        savedAllowFutureEpoch = System.getProperty(ALLOW_FUTURE_EPOCH_PROP);
        System.clearProperty(ALLOW_FUTURE_EPOCH_PROP);
        ignoreException("Overriding roll epoch from existing metadata");
    }

    @After
    public void restoreSystemProperty() {
        if (savedAllowFutureEpoch == null) {
            System.clearProperty(ALLOW_FUTURE_EPOCH_PROP);
        } else {
            System.setProperty(ALLOW_FUTURE_EPOCH_PROP, savedAllowFutureEpoch);
        }
    }

    private File createPersistedQueueAtFutureEpoch(long persistedEpoch) {
        File dir = getTmpDir();
        // Create queue at a clock >= persistedEpoch so records are validly written and persisted
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(RollCycles.FAST_DAILY)
                .timeProvider(new SetTimeProvider(Instant.ofEpochMilli(persistedEpoch + DAY)))
                .epoch(persistedEpoch)
                .build();
             ExcerptAppender appender = queue.createAppender()) {
            appender.writeText("persisted-record");
        }
        return dir;
    }

    @Test
    public void existingFutureEpochQueueAllowsReadOnlyInspection() {
        long persistedEpoch = NOW + 3 * DAY;
        File dir = createPersistedQueueAtFutureEpoch(persistedEpoch);

        if (OS.isWindows())
            expectException("Read-only mode is not supported on Windows");
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(RollCycles.FAST_DAILY)
                .timeProvider(new SetTimeProvider(Instant.ofEpochMilli(NOW)))
                .readOnly(true);
        if (OS.isWindows()) {
            // The builder falls back to writable mode, so the epoch guard must still apply.
            IllegalStateException failure = assertThrows(IllegalStateException.class, builder::build);
            assertTrue(failure.getMessage(), failure.getMessage().contains("is in the future"));
            return;
        }
        try (SingleChronicleQueue roQueue = builder.build();
             ExcerptTailer tailer = roQueue.createTailer()) {
            assertEquals(persistedEpoch, roQueue.epoch());
            assertEquals("persisted-record", tailer.readText());
        }
    }

    @Test
    public void existingFutureEpochQueueRejectsWritableOpenByDefault() {
        long persistedEpoch = NOW + 3 * DAY;
        File dir = createPersistedQueueAtFutureEpoch(persistedEpoch);

        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(RollCycles.FAST_DAILY)
                .timeProvider(new SetTimeProvider(Instant.ofEpochMilli(NOW)));

        IllegalStateException ex = assertThrows(IllegalStateException.class, builder::build);
        assertTrue(ex.getMessage(), ex.getMessage().contains("Existing queue metadata epoch"));
        assertTrue(ex.getMessage(), ex.getMessage().contains("in the future"));
    }

    @Test
    public void existingFutureEpochQueueAllowsWritableOpenWithBuilderOverride() {
        long persistedEpoch = NOW + 3 * DAY;
        File dir = createPersistedQueueAtFutureEpoch(persistedEpoch);

        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(RollCycles.FAST_DAILY)
                .timeProvider(new SetTimeProvider(Instant.ofEpochMilli(NOW)));
        setAllowFutureEpoch(builder, true);

        try (SingleChronicleQueue queue = builder.build();
             ExcerptTailer tailer = queue.createTailer()) {
            assertEquals(persistedEpoch, queue.epoch());
            assertEquals("persisted-record", tailer.readText());
        }
    }

    @Test
    public void existingFutureEpochQueueAllowsWritableOpenWithSystemPropertyOverride() {
        assertEquals(ALLOW_FUTURE_EPOCH_PROP, allowFutureEpochPropertyConstant());
        long persistedEpoch = NOW + 3 * DAY;
        File dir = createPersistedQueueAtFutureEpoch(persistedEpoch);

        for (String truthy : new String[]{"true", "t", "T", "yes", "y", "Y", "1", "on", "  y  "}) {
            System.setProperty(ALLOW_FUTURE_EPOCH_PROP, truthy);
            try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir)
                    .rollCycle(RollCycles.FAST_DAILY)
                    .timeProvider(new SetTimeProvider(Instant.ofEpochMilli(NOW)))
                    .build();
                 ExcerptTailer tailer = queue.createTailer()) {
                assertEquals("Expected truthy value " + truthy, persistedEpoch, queue.epoch());
                assertEquals("persisted-record", tailer.readText());
            }
        }

        for (String falsy : new String[]{"false", "f", "F", "no", "n", "N", "0", "off", "  n  "}) {
            System.setProperty(ALLOW_FUTURE_EPOCH_PROP, falsy);
            SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(dir)
                    .rollCycle(RollCycles.FAST_DAILY)
                    .timeProvider(new SetTimeProvider(Instant.ofEpochMilli(NOW)));
            assertThrows("Expected falsy value " + falsy + " to reject", IllegalStateException.class, builder::build);
        }

        ignoreException("Invalid boolean system property");
        System.setProperty(ALLOW_FUTURE_EPOCH_PROP, "maybe");
        SingleChronicleQueueBuilder invalidPropBuilder = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(RollCycles.FAST_DAILY)
                .timeProvider(new SetTimeProvider(Instant.ofEpochMilli(NOW)));
        assertThrows(IllegalStateException.class, invalidPropBuilder::build);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void invalidBooleanSystemPropertyWarnsOncePerDistinctValue() throws Exception {
        ignoreException("Invalid boolean system property");
        long persistedEpoch = NOW + 3 * DAY;
        File dir = createPersistedQueueAtFutureEpoch(persistedEpoch);
        Field recField = QueueTestCommon.class.getDeclaredField("recordedExceptions");
        recField.setAccessible(true);
        Map<ExceptionKey, Integer> recorded = (Map<ExceptionKey, Integer>) recField.get(this);

        System.setProperty(ALLOW_FUTURE_EPOCH_PROP, "invalid-once-alpha");
        for (int i = 0; i < 3; i++) {
            SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(dir)
                    .rollCycle(RollCycles.FAST_DAILY)
                    .timeProvider(new SetTimeProvider(Instant.ofEpochMilli(NOW)));
            assertThrows(IllegalStateException.class, builder::build);
        }
        assertEquals("Expected exactly one warning for repeated invalid value",
                1, countRecordedWarnings(recorded, "invalid-once-alpha"));

        System.setProperty(ALLOW_FUTURE_EPOCH_PROP, "invalid-once-beta");
        for (int i = 0; i < 2; i++) {
            SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(dir)
                    .rollCycle(RollCycles.FAST_DAILY)
                    .timeProvider(new SetTimeProvider(Instant.ofEpochMilli(NOW)));
            assertThrows(IllegalStateException.class, builder::build);
        }
        assertEquals("Expected no extra warning for alpha",
                1, countRecordedWarnings(recorded, "invalid-once-alpha"));
        assertEquals("Expected exactly one warning for second distinct invalid value",
                1, countRecordedWarnings(recorded, "invalid-once-beta"));
    }

    private static int countRecordedWarnings(Map<ExceptionKey, Integer> recorded, String token) {
        int total = 0;
        for (Map.Entry<ExceptionKey, Integer> entry : recorded.entrySet()) {
            if (entry.getKey().message != null
                    && entry.getKey().message.contains("Invalid boolean system property")
                    && entry.getKey().message.contains(token)) {
                total += entry.getValue();
            }
        }
        return total;
    }

    @Test
    public void newQueueRejectsFutureEpochBeforeCreatingMetadataAndRespectsExactBoundary() {
        File dir = getTmpDir();
        // Exact one-cycle boundary: NOW + DAY -> cycle -1 (rejected)
        SingleChronicleQueueBuilder atBoundary = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(RollCycles.FAST_DAILY)
                .timeProvider(new SetTimeProvider(Instant.ofEpochMilli(NOW)))
                .epoch(NOW + DAY);
        IllegalStateException ex = assertThrows(IllegalStateException.class, atBoundary::build);
        assertTrue(ex.getMessage(), ex.getMessage().contains("Configured epoch"));
        assertFalse("rejected future epoch must not leave metadata.cq4t behind",
                new File(dir, SingleChronicleQueue.QUEUE_METADATA_FILE).exists());

        // One millisecond inside the boundary: NOW + DAY - 1 -> cycle 0 (accepted)
        try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(RollCycles.FAST_DAILY)
                .timeProvider(new SetTimeProvider(Instant.ofEpochMilli(NOW)))
                .epoch(NOW + DAY - 1)
                .build();
             ExcerptAppender appender = queue.createAppender();
             ExcerptTailer tailer = queue.createTailer()) {
            assertEquals(0, queue.cycle());
            appender.writeText("boundary-ok");
            assertEquals("boundary-ok", tailer.readText());
        }
    }

    @Test
    public void intOverflowReportsOverflowInsteadOfFutureEpoch() {
        File dir = getTmpDir();
        long farAheadNow = (1L + Integer.MAX_VALUE) * 1_000L + 5_000L;
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(dir)
                .rollCycle(TestRollCycles.TEST_SECONDLY)
                .timeProvider(new SetTimeProvider(Instant.ofEpochMilli(farAheadNow)))
                .epoch(0L);
        IllegalStateException ex = assertThrows(IllegalStateException.class, builder::build);
        assertTrue(ex.getMessage(), ex.getMessage().contains("int overflow"));
        assertFalse(ex.getMessage(), ex.getMessage().contains("in the future"));
    }

    @Test
    public void timeoutMSRejectsNegativeInFluentSetterAndAcceptsZeroOrPositive() {
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(getTmpDir());
        assertThrows(IllegalArgumentException.class, () -> builder.timeoutMS(-1));
        assertThrows(IllegalArgumentException.class, () -> builder.timeoutMS(Long.MIN_VALUE));
        assertEquals(10_000L, builder.timeoutMS());

        assertEquals(0L, builder.timeoutMS(0).timeoutMS());
        assertEquals(5_000L, builder.timeoutMS(5_000).timeoutMS());
    }

    @Test
    public void yamlNegativeTimeoutMSWarnsAndFallsBackToDefault() {
        ignoreException("Invalid negative timeoutMS");
        File dir = getTmpDir();
        SingleChronicleQueueBuilder yamlBuilder = Marshallable.fromString(
                "!net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder {\n" +
                        "  path: \"" + dir.getAbsolutePath().replace("\\", "\\\\") + "\",\n" +
                        "  timeoutMS: -500\n" +
                        "}\n");
        assertEquals(10_000L, yamlBuilder.timeoutMS());
        try (SingleChronicleQueue queue = yamlBuilder.build()) {
            assertEquals(10_000L, yamlBuilder.timeoutMS());
            assertTrue("Expected default timeoutMS (>= 10000), got " + queue.timeoutMS, queue.timeoutMS >= 10_000L);
        }
    }
}
