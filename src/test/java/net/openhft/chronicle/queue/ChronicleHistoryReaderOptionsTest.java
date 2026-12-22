/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue;

import net.openhft.chronicle.queue.reader.ChronicleHistoryReader;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Options;
import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.io.StringWriter;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Validation of the measurement window and of the {@code -t}, {@code -i}, {@code -w} and {@code -u}
 * options of {@link ChronicleHistoryReaderMain}.
 */
public class ChronicleHistoryReaderOptionsTest {

    @TempDir
    Path dir;

    @Test
    public void returningFromExitKeepsTheOptionFailureAsCause() {
        class EmbeddedMain extends ChronicleHistoryReaderMain {
            @Override
            protected void exit(int status) {
                assertEquals(1, status);
            }
        }
        EmbeddedMain main = new EmbeddedMain();
        assertCause(main, "-i", "many", NumberFormatException.class);
        assertCause(main, "-u", "2147483648", NumberFormatException.class);
        assertCause(main, "-w", "weeks", NumberFormatException.class);
        assertCause(main, "-t", "fortnights", IllegalArgumentException.class);
        assertCause(main, "-w", "-1", IllegalArgumentException.class);
    }

    private void assertCause(ChronicleHistoryReaderMain main, String option, String value,
                             Class<? extends IllegalArgumentException> expected) {
        IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
                () -> main.run(new String[]{"-d", dir.toString(), option, value}));
        assertEquals("Invalid value for " + option + ": " + value, failure.getMessage());
        assertNotNull(failure.getCause());
        assertEquals(expected, failure.getCause().getClass());
    }

    @Test
    public void negativeMeasurementWindowIsRejected() {
        try (ChronicleHistoryReader reader = new ChronicleHistoryReader()) {
            try {
                reader.withMeasurementWindow(-5);
                fail("Expected IllegalArgumentException");
            } catch (IllegalArgumentException e) {
                assertTrue(e.getMessage().contains("-5"), e.getMessage());
            }
            try {
                reader.withMeasurementWindow(Long.MIN_VALUE);
                fail("Expected IllegalArgumentException");
            } catch (IllegalArgumentException e) {
                // expected
            }
        }
    }

    @Test
    public void zeroAndPositiveMeasurementWindowsAreAccepted() {
        try (RecordingReader reader = new RecordingReader()) {
            reader.withMeasurementWindow(0);
            assertEquals(0L, reader.windowNanos());
            reader.withTimeUnit(TimeUnit.MICROSECONDS).withMeasurementWindow(3);
            assertEquals(3000L, reader.windowNanos());
        }
    }

    @Test
    public void timeUnitAcceptsHelpTextSpellingAndAnyCase() throws Exception {
        assertEquals(TimeUnit.NANOSECONDS, runWithTimeUnit("nanos"));
        assertEquals(TimeUnit.NANOSECONDS, runWithTimeUnit("nanoseconds"));
        assertEquals(TimeUnit.NANOSECONDS, runWithTimeUnit("NANOSECONDS"));
        assertEquals(TimeUnit.MICROSECONDS, runWithTimeUnit("micros"));
        assertEquals(TimeUnit.MILLISECONDS, runWithTimeUnit("Millis"));
        assertEquals(TimeUnit.SECONDS, runWithTimeUnit("seconds"));
    }

    @Test
    public void helpTextNamesTheDefaultTimeUnit() {
        final String description = new ChronicleHistoryReaderMain().options().getOption("t").getDescription();
        assertTrue(description.contains("NANOSECONDS"), description);
    }

    @Test
    public void unknownTimeUnitPrintsUsage() throws Exception {
        assertInvalid("-t", "fortnights");
    }

    @Test
    public void nonNumericIgnorePrintsUsage() throws Exception {
        assertInvalid("-i", "1e3");
    }

    @Test
    public void nonNumericWindowPrintsUsage() throws Exception {
        assertInvalid("-w", "abc");
    }

    @Test
    public void negativeWindowPrintsUsage() throws Exception {
        assertInvalid("-w", "-5");
    }

    @Test
    public void nonNumericSummaryOffsetPrintsUsage() throws Exception {
        assertInvalid("-u", "x");
    }

    private TimeUnit runWithTimeUnit(String unit) throws Exception {
        final TestMain main = new TestMain();
        main.run(new String[]{"-d", dir.toString(), "-t", unit});
        assertTrue(main.reader.executed);
        return main.reader.unit();
    }

    private void assertInvalid(String option, String value) throws Exception {
        final TestMain main = new TestMain();
        try {
            main.run(new String[]{"-d", dir.toString(), option, value});
            fail("Expected usage to be printed for " + option + " " + value);
        } catch (HelpExit e) {
            assertEquals(1, e.status);
            final String help = main.helpOutput.toString();
            assertTrue(help.contains("Invalid value for " + option + ": " + value), help);
            assertTrue(help.contains("usage: TestMain"), help);
        }
        assertFalse(main.reader.executed);
        assertTrue(main.reader.closed);
    }

    private static final class TestMain extends ChronicleHistoryReaderMain {
        final RecordingReader reader = new RecordingReader();
        final StringBuilder helpOutput = new StringBuilder();

        @Override
        protected ChronicleHistoryReader chronicleHistoryReader() {
            return reader;
        }

        @Override
        protected void printHelpAndExit(Options options, int status, String message) {
            final StringWriter sw = new StringWriter();
            final PrintWriter pw = new PrintWriter(sw);
            new HelpFormatter().printHelp(pw, 180, getClass().getSimpleName(), message, options,
                    HelpFormatter.DEFAULT_LEFT_PAD, HelpFormatter.DEFAULT_DESC_PAD, null, true);
            pw.flush();
            helpOutput.append(sw);
            throw new HelpExit(status);
        }
    }

    private static final class RecordingReader extends ChronicleHistoryReader {
        boolean executed;
        boolean closed;

        @Override
        public void execute() {
            executed = true;
        }

        @Override
        public void close() {
            closed = true;
        }

        TimeUnit unit() {
            return timeUnit;
        }

        long windowNanos() {
            return measurementWindowNanos;
        }
    }

    private static final class HelpExit extends RuntimeException {
        private static final long serialVersionUID = 1L;
        final int status;

        HelpExit(int status) {
            this.status = status;
        }
    }
}
