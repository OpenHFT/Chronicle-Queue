/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.reader;

import net.openhft.chronicle.bytes.MethodReader;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.util.Histogram;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueue;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import net.openhft.chronicle.queue.util.ToolsUtil;
import net.openhft.chronicle.wire.*;
import org.jetbrains.annotations.NotNull;

import java.io.Closeable;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * Implementation of the {@link HistoryReader} interface, providing functionality for reading and processing
 * historical Chronicle Queue data with timing and histogram-based metrics.
 * <p>
 * This class allows the user to read messages from a Chronicle Queue and process them with the help of
 * histograms and timing windows. Various options such as progress reporting, time unit settings, and
 * histogram management are available for customization.
 */
public class ChronicleHistoryReader implements HistoryReader, Closeable {

    private static final int SUMMARY_OUTPUT_UNSET = -999;
    public static final String SEPARATOR = "_";
    protected Path basePath;
    protected Consumer<String> messageSink;
    protected boolean progress = false;
    protected TimeUnit timeUnit = TimeUnit.NANOSECONDS;
    protected boolean histosByMethod = false;
    protected Map<String, Histogram> histos = new LinkedHashMap<>();
    protected long ignore = 0;
    protected long counter = 0;
    protected long measurementWindowNanos = 0;
    protected long firstTimeStampNanos = 0;
    protected long lastWindowCount = 0;
    protected boolean windowInitialized = false;
    protected long lateSamples = 0;
    protected long windowLateSamples = 0;
    protected int summaryOutputOffset = SUMMARY_OUTPUT_UNSET;
    protected Long startIndex;
    protected Supplier<Histogram> histoSupplier = () -> new Histogram(60, 4);
    protected int lastHistosSize = 0;
    protected ExcerptTailer tailer;

    static {
        ToolsUtil.warnIfResourceTracing();
    }

    /**
     * Sets the message sink, which is a consumer to handle each processed message.
     *
     * @param messageSink The consumer to handle processed messages
     * @return The current instance of {@link ChronicleHistoryReader}
     */
    @Override
    public ChronicleHistoryReader withMessageSink(final Consumer<String> messageSink) {
        this.messageSink = messageSink;
        return this;
    }

    /**
     * Sets the base path for the Chronicle Queue.
     *
     * @param path The path to the Chronicle Queue directory
     * @return The current instance of {@link ChronicleHistoryReader}
     */
    @Override
    public ChronicleHistoryReader withBasePath(final Path path) {
        this.basePath = path;
        return this;
    }

    /**
     * Enables or disables progress reporting.
     *
     * @param p True to enable progress reporting, false otherwise
     * @return The current instance of {@link ChronicleHistoryReader}
     */
    @Override
    public ChronicleHistoryReader withProgress(boolean p) {
        this.progress = p;
        return this;
    }

    /**
     * Sets the time unit for measurements.
     *
     * @param p The {@link TimeUnit} to be used for time-based measurements
     * @return The current instance of {@link ChronicleHistoryReader}
     */
    @Override
    public ChronicleHistoryReader withTimeUnit(TimeUnit p) {
        this.timeUnit = p;
        return this;
    }

    /**
     * Enables or disables method-specific histograms.
     *
     * @param b True to enable histograms by method, false otherwise
     * @return The current instance of {@link ChronicleHistoryReader}
     */
    @Override
    public ChronicleHistoryReader withHistosByMethod(boolean b) {
        this.histosByMethod = b;
        return this;
    }

    /**
     * Sets the number of messages to ignore at the start.
     *
     * @param ignore The number of messages to ignore
     * @return The current instance of {@link ChronicleHistoryReader}
     */
    @Override
    public ChronicleHistoryReader withIgnore(long ignore) {
        this.ignore = ignore;
        return this;
    }

    /**
     * Sets the measurement window size in the configured time unit.
     *
     * @param measurementWindow The size of the measurement window
     * @return The current instance of {@link ChronicleHistoryReader}
     */
    @Override
    public ChronicleHistoryReader withMeasurementWindow(long measurementWindow) {
        if (measurementWindow < 0)
            throw new IllegalArgumentException("measurementWindow must be >= 0 (0 = single summary), was " + measurementWindow);
        this.measurementWindowNanos = timeUnit.toNanos(measurementWindow);
        return this;
    }

    @Override
    public ChronicleHistoryReader withSummaryOutput(int offset) {
        this.summaryOutputOffset = offset;
        return this;
    }

    @Override
    public ChronicleHistoryReader withStartIndex(long startIndex) {
        this.startIndex = startIndex;
        return this;
    }

    @Override
    public ChronicleHistoryReader withHistoSupplier(Supplier<Histogram> histoSupplier) {
        this.histoSupplier = histoSupplier;
        return this;
    }

    /**
     * Creates and returns a new {@link ChronicleQueue} instance if the current tailer is null or closed.
     * Otherwise, returns the current tailer's queue. This method throws an exception if the base path does not exist.
     *
     * @return A new or cached {@link ChronicleQueue} instance
     * @throws IllegalArgumentException if the base path does not exist or if the start index could not be moved to
     */
    @NotNull
    protected ChronicleQueue createQueue() {
        if (tailer != null && ! tailer.queue().isClosed()) {
            return tailer.queue();
        }
        if (!Files.exists(basePath)) {
            throw new IllegalArgumentException(String.format("Path %s does not exist", basePath));
        }
        // TODO: allow builder to be overridden
        SingleChronicleQueue queue = SingleChronicleQueueBuilder
                .binary(basePath.toFile())
                .readOnly(true)
                .build();
        try {
            tailer = queue.createTailer();
            if (startIndex != null && !tailer.moveToIndex(startIndex))
                throw new IllegalArgumentException("Could not move to startIndex " + Long.toHexString(startIndex));
            return queue;
        } catch (RuntimeException | Error failure) {
            net.openhft.chronicle.core.io.Closeable.closeQuietly(tailer, queue);
            tailer = null;
            throw failure;
        }
    }

    /**
     * Executes the reading of the Chronicle Queue and outputs data if no measurement window is set.
     */
    @Override
    public void execute() {
        readChronicle();
        if (measurementWindowNanos == 0 || histos.values().stream().anyMatch(h -> h.totalCount() > 0))
            outputData();
    }

    /**
     * Returns the number of out-of-order history samples whose origin timestamp belonged to an
     * already-flushed prior measurement window and were excluded from contaminating later windows.
     */
    public long lateSamples() {
        return lateSamples;
    }

    /**
     * Reads messages from the Chronicle Queue, processing each one and updating histograms.
     * Progress is reported if enabled, and histograms are returned after reading.
     *
     * @return A map of histograms representing message processing metrics
     */
    @Override
    public Map<String, Histogram> readChronicle() {
        createQueue();
        resetHistos();
        windowInitialized = false;
        lateSamples = 0;
        windowLateSamples = 0;

        // we have to create MR every time so that it refers to our MessageHistory
        final WireParselet parselet = parselet();
        final FieldNumberParselet fieldNumberParselet = (methodId, wire) -> parselet.accept(methodIdToName(methodId), wire.read());
        final MessageHistory prev = MessageHistory.get();
        MessageHistory.emptyHistory();
        try (final MethodReader mr = new VanillaMethodReader(tailer, true, parselet, fieldNumberParselet, null, parselet)) {
            while (!Thread.currentThread().isInterrupted() && mr.readOne()) {
                ++counter;
                if (this.progress && counter % 1_000_000L == 0) {
                    Jvm.debug().on(getClass(), "Progress: " + counter);
                }
            }
        } finally {
            MessageHistory.set(prev);
        }
        flushLateSampleWarning();

        return histos;
    }

    /**
     * Converts a method ID to its corresponding name.
     *
     * @param methodId The method ID
     * @return The method name as a string
     */
    @NotNull
    protected String methodIdToName(long methodId) {
        return Long.toString(methodId);
    }

    /**
     * Outputs the data, either as a summary or as percentile-based timings depending on the configuration.
     */
    @Override
    public void outputData() {
        if (summaryOutputOffset != SUMMARY_OUTPUT_UNSET)
            printSummary();
        else
            printPercentilesSummary();
    }

    private static final double[] TABLE_PERCENTILES = {0.5, 0.9, 0.99, 0.999, 0.9999, 0.99999, 0.999999, 1.0};
    private static final String[] TABLE_ROWS = {"count:", "50:", "90:", "99:", "99.9:", "99.99:", "99.999:", "99.9999:", "worst:"};

    /** Print only the percentile values available for each histogram, under their matching labels. */
    private void printPercentilesSummary() {
        if (histos.isEmpty()) {
            messageSink.accept("No data");
            return;
        }
        messageSink.accept("Timings below in " + timeUnit.name());
        StringBuilder header = new StringBuilder("sourceId        ");
        StringBuilder[] rows = new StringBuilder[TABLE_ROWS.length];
        for (int i = 0; i < rows.length; i++)
            rows[i] = new StringBuilder(String.format(java.util.Locale.ROOT, "%-16s", TABLE_ROWS[i]));

        for (Map.Entry<String, Histogram> entry : histos.entrySet()) {
            Histogram histogram = entry.getValue();
            double[] fractions = Histogram.percentilesFor(histogram.totalCount());
            double[] values = histogram.getPercentiles();
            String[] cells = new String[rows.length];
            cells[0] = Long.toString(histogram.totalCount());
            for (int i = 0; i < TABLE_PERCENTILES.length; i++) {
                int index = Arrays.binarySearch(fractions, TABLE_PERCENTILES[i]);
                cells[i + 1] = index < 0 ? "" : Long.toString(timeUnit.convert((long) values[index], TimeUnit.NANOSECONDS));
            }
            int width = Math.max(12, entry.getKey().length());
            for (String cell : cells)
                width = Math.max(width, cell.length());
            appendCell(header, entry.getKey(), width);
            for (int i = 0; i < rows.length; i++)
                appendCell(rows[i], cells[i], width);
        }
        messageSink.accept(header.toString());
        for (StringBuilder row : rows)
            messageSink.accept(row.toString());
    }

    private static void appendCell(StringBuilder row, String cell, int width) {
        for (int i = cell.length(); i < width; i++)
            row.append(' ');
        row.append(cell).append(' ');
    }

    /**
     * Prints a summary of the histograms.
     */
    private void printSummary() {
        if (histos.size() > lastHistosSize) {
            messageSink.accept("relative_ts," + String.join(",", histos.keySet()));
            lastHistosSize = histos.size();
        }
        long tsSinceStart = (lastWindowCount * measurementWindowNanos) - firstTimeStampNanos;
        messageSink.accept(
                timeUnit.convert(tsSinceStart, TimeUnit.NANOSECONDS) + "," +
                        histos.values().stream().
                                map(h -> Long.toString(timeUnit.convert((long) offset(h.getPercentiles(), summaryOutputOffset), TimeUnit.NANOSECONDS))).
                                collect(Collectors.joining(",")));
    }

    /**
     * Calculates the value at a specified percentile offset.
     *
     * @param percentiles The array of percentile values
     * @param offset      The percentile offset
     * @return The value at the specified percentile
     */
    private double offset(double[] percentiles, int offset) {
        return offset >= 0 ? percentiles[offset] : percentiles[percentiles.length + offset];
    }

    /**
     * Creates a {@link WireParselet} for processing Chronicle Queue messages.
     *
     * @return A new {@link WireParselet} instance
     */
    protected WireParselet parselet() {
        return (methodName, v) -> {
            v.skipValue();
            if (counter < ignore)
                return;
            final MessageHistory history = MessageHistory.get();
            if (history == null)
                return;

            if (measurementWindowNanos > 0 && history.timings() > 0 && history.sources() > 0) {
                long firstTiming = history.timing(0);
                long windowCount = firstTiming / measurementWindowNanos;
                if (!windowInitialized) {
                    firstTimeStampNanos = firstTiming;
                    lastWindowCount = windowCount;
                    windowInitialized = true;
                } else if (windowCount < lastWindowCount) {
                    lateSamples++;
                    windowLateSamples++;
                    return;
                } else if (windowCount > lastWindowCount) {
                    windowPassed();
                    lastWindowCount = windowCount;
                }
            }

            processMessage(methodName, history);
        };
    }

    /**
     * Processes a message and updates the histograms based on timing data.
     *
     * @param methodName The name of the method being processed
     * @param history    The {@link MessageHistory} for the message
     */
    protected void processMessage(CharSequence methodName, MessageHistory history) {
        CharSequence extraHistoId = histosByMethod ? (SEPARATOR + methodName) : "";
        long lastTime = 0;
        // if the tailer has recordHistory (sourceId != 0) then the MessageHistory will be
        // written with a single timing and nothing else. This is then carried through
        int firstWriteOffset = history.timings() - (history.sources() * 2);
        if (!(firstWriteOffset == 0 || firstWriteOffset == 1)) {
            Jvm.warn().on(getClass(), "firstWriteOffset is not 0 or 1 for " + history);
            return;
        }
        for (int sourceIndex = 0; sourceIndex < history.sources(); sourceIndex++) {
            String histoId = Integer.toString(history.sourceId(sourceIndex)) + extraHistoId;
            Histogram histo = histos.computeIfAbsent(histoId, s -> histogram());
            long receivedByThisComponent = history.timing((2 * sourceIndex) + firstWriteOffset);
            long processedByThisComponent = history.timing((2 * sourceIndex) + firstWriteOffset + 1);
            histo.sample((double) (processedByThisComponent - receivedByThisComponent));
            if (lastTime == 0 && firstWriteOffset > 0) {
                Histogram histo1 = histos.computeIfAbsent("startTo" + histoId, s -> histogram());
                histo1.sample((double) (receivedByThisComponent - history.timing(0)));
            } else if (lastTime != 0) {
                Histogram histo1 = histos.computeIfAbsent(history.sourceId(sourceIndex - 1) + "to" + histoId, s -> histogram());
                // here we are comparing System.nanoTime across processes. YMMV
                histo1.sample((double) (receivedByThisComponent - lastTime));
            }
            lastTime = processedByThisComponent;
        }
        if (history.sources() > 1) {
            Histogram histoE2E = histos.computeIfAbsent("endToEnd", s -> histogram());
            histoE2E.sample((double) (history.timing(history.timings() - 1) - history.timing(0)));
        }
    }

    /**
     * Handles when a measurement window has passed, outputting the data and resetting histograms.
     */
    protected void windowPassed() {
        flushLateSampleWarning();
        outputData();
        resetHistos();
    }

    private void flushLateSampleWarning() {
        if (windowLateSamples > 0) {
            Jvm.warn().on(getClass(), "Excluded " + windowLateSamples
                    + " out-of-order history sample(s) from prior window(s) during window " + lastWindowCount);
            windowLateSamples = 0;
        }
    }

    /**
     * Resets all histograms to their initial state.
     */
    private void resetHistos() {
        histos.values().forEach(Histogram::reset);
    }

    /**
     * Creates a new {@link Histogram} instance using the configured supplier.
     *
     * @return A new {@link Histogram} instance
     */
    @NotNull
    protected Histogram histogram() {
        return histoSupplier.get();
    }

    /**
     * Closes the tailer and the associated queue.
     */
    @Override
    public void close() {
        if (tailer != null)
            tailer.queue().close();
    }
}
