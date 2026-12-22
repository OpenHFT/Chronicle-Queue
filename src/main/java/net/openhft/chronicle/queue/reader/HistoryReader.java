/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.reader;

import net.openhft.chronicle.core.util.Histogram;
import net.openhft.chronicle.queue.ChronicleQueue;
import org.jetbrains.annotations.NotNull;

import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Interface representing a history reader, designed to read from a {@link ChronicleQueue}
 * and collect latency histograms from the queue entries over time.
 * <p>This interface provides methods for configuring the reader, managing message sinks,
 * and accumulating histograms for performance analysis. It supports flexible options such as
 * setting the base path, start index, measurement windows, and other performance metrics.
 */
public interface HistoryReader {

    /**
     * Sets the message sink to handle output messages processed by the reader.
     *
     * @param messageSink The consumer for processing message strings
     * @return The current instance of {@link HistoryReader}
     */
    HistoryReader withMessageSink(final Consumer<String> messageSink);

    /**
     * Sets the base path for the {@link ChronicleQueue} that the history reader will operate on.
     *
     * @param path The base directory path for the Chronicle Queue
     * @return The current instance of {@link HistoryReader}
     */
    HistoryReader withBasePath(final Path path);

    /**
     * Enables or disables progress reporting.
     *
     * @param p {@code true} to enable progress reporting, {@code false} otherwise
     * @return The current instance of {@link HistoryReader}
     */
    HistoryReader withProgress(boolean p);

    /**
     * Sets the time unit for measurements.
     *
     * @param p The {@link TimeUnit} to be used for time-based measurements
     * @return The current instance of {@link HistoryReader}
     */
    HistoryReader withTimeUnit(TimeUnit p);

    /**
     * Enables or disables histograms by method.
     *
     * @param b {@code true} to enable histograms by method, {@code false} otherwise
     * @return The current instance of {@link HistoryReader}
     */
    HistoryReader withHistosByMethod(boolean b);

    /**
     * Sets the number of initial messages to ignore at the start.
     *
     * @param ignore The number of messages to ignore
     * @return The current instance of {@link HistoryReader}
     */
    HistoryReader withIgnore(long ignore);

    /**
     * Sets the measurement window size in the currently configured time unit. Set the time unit first.
     * A window of 0 means a single summary is output at the end.
     *
     * @param measurementWindow The size of the measurement window, 0 or more
     * @return The current instance of {@link HistoryReader}
     * @throws IllegalArgumentException if {@code measurementWindow} is negative
     */
    HistoryReader withMeasurementWindow(long measurementWindow);

    /**
     * Selects one value per histogram for CSV output. The offset indexes that histogram's
     * {@link Histogram#getPercentiles()} array. Negative offsets count from the end.
     * Offsets 0, 1 and 2 select the 50th, 90th and 99th percentiles. Use -1 for the worst.
     * Other offsets must exist in every column and can represent different percentiles.
     *
     * @param offset index into each column's percentile array
     * @return this reader
     */
    HistoryReader withSummaryOutput(int offset);

    /**
     * Sets the start index for reading the queue.
     *
     * @param startIndex The start index to begin reading from
     * @return The current instance of {@link HistoryReader}
     */
    HistoryReader withStartIndex(long startIndex);

    /**
     * Sets the supplier for histograms.
     *
     * @param histoSupplier The supplier for providing histograms
     * @return The current instance of {@link ChronicleHistoryReader}
     */
    ChronicleHistoryReader withHistoSupplier(Supplier<Histogram> histoSupplier);

    /**
     * Executes the history reader to process messages from the queue.
     */
    void execute();

    /**
     * Reads messages from the queue until the end, accumulating latency histograms.
     * This method can be called repeatedly and will continue from where the last call finished.
     *
     * @return A map of histograms representing message processing metrics
     */
    Map<String, Histogram> readChronicle();

    /**
     * Outputs the collected data from the histograms.
     */
    void outputData();

    /**
     * Creates and returns a new history reader that will use
     * the queue located at {@link #withBasePath } provided later.
     *
     * @return a new history reader that will use
     * the queue located at {@link #withBasePath } provided later
     */
    static HistoryReader create() {
        return new ChronicleHistoryReader();
    }

    /**
     * Intended to create a new history reader that will use
     * the provided {@code queueSupplier} to provide the queue.
     * <p>
     * This method is not implemented yet and always throws {@link UnsupportedOperationException}.
     *
     * @param queueSupplier supplies the queue to be read from
     * @return a new {@code HistoryReader} that will read from the supplied queue.
     * @throws UnsupportedOperationException always, as this method is not implemented
     */
    static HistoryReader create(@NotNull final Supplier<? extends ChronicleQueue> queueSupplier) {
        throw new UnsupportedOperationException("TODO");
    }
}
