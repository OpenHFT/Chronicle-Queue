/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue;

import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.threads.EventHandler;
import net.openhft.chronicle.core.time.TimeProvider;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.impl.single.Pretoucher;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import net.openhft.chronicle.queue.util.PretouchUtil;
import net.openhft.chronicle.wire.BinaryMethodWriterInvocationHandler;
import net.openhft.chronicle.wire.MarshallableOut;
import net.openhft.chronicle.wire.VanillaMethodWriterBuilder;
import net.openhft.chronicle.wire.WireType;
import org.jetbrains.annotations.NotNull;

import java.io.File;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static net.openhft.chronicle.queue.impl.single.ThreadLocalAppender.acquireThreadLocalAppender;

/**
 * <em>Chronicle</em> (in a generic sense) is a Java project focused on building a persisted low
 * latency messaging framework for high performance and critical applications.
 * <p> Using non-heap storage options <em>Chronicle</em> provides a processing environment where
 * applications does not suffer from <em>GarbageCollection</em>. <em>GarbageCollection</em> (GC) may
 * slow down your critical operations non-deterministically at any time.. In order to avoid
 * non-determinism and escape from GC delays off-heap memory solutions are addressed. The main idea
 * is to manage your memory manually so does not suffer from GC. Chronicle behaves like a management
 * interface over off-heap memory so you can build your own solutions over it.
 * <p><em>Chronicle</em> uses RandomAccessFiles while managing memory and this choice brings lots of
 * possibility. Random access files permit non-sequential, or random, access to a file's contents.
 * To access a file randomly, you open the file, seek a particular location, and read from or
 * writeBytes to that file. RandomAccessFiles can be seen as "large" C-type byte arrays that you can
 * access any random index "directly" using pointers. File portions can be used as ByteBuffers if
 * the portion is mapped into memory.
 * <p>{@link ChronicleQueue} (now in the specific sense) is the main interface for management and
 * can be seen as the "Collection class" of the <em>Chronicle</em> environment. You will reserve a
 * portion of memory and then put/fetch/update records using the {@link ChronicleQueue}
 * interface.
 * <p>{@link ExcerptCommon} is the main data container in a {@link ChronicleQueue}, each Chronicle
 * is composed of Excerpts. Putting data to a queue means starting a new Excerpt, writing data into
 * it and finishing the Excerpt at the upper.
 * <p>While {@link ExcerptCommon} is a generic purpose container allowing for remote access, it also
 * has more specialized counterparts for sequential operations. See {@link ExcerptTailer} and {@link
 * ExcerptAppender}
 *
 * @author peter.lawrey
 */
public interface ChronicleQueue extends Closeable {

    /**
     * Creates and returns a new {@link ChronicleQueue} that will be backed by
     * files located in the directory named by the provided {@code pathName}.
     *
     * @param pathName of the directory to use for storing the queue
     * @return a new {@link ChronicleQueue} that will be stored
     * in the directory given by the provided {@code pathName}
     * @throws NullPointerException if the provided {@code pathName} is {@code null}.
     */
    @NotNull
    static ChronicleQueue single(@NotNull final String pathName) {
        return SingleChronicleQueueBuilder.single(pathName).build();
    }

    /**
     * Creates and returns a new {@link SingleChronicleQueueBuilder}.
     * <p>
     * The builder can be used to build a ChronicleQueue.
     *
     * @return a new {@link SingleChronicleQueueBuilder}
     */
    @NotNull
    static SingleChronicleQueueBuilder singleBuilder() {
        return SingleChronicleQueueBuilder.single();
    }

    /**
     * Creates and returns a new {@link SingleChronicleQueueBuilder} that will
     * be pre-configured to use files located in the directory named by the
     * provided {@code pathName}.
     *
     * @param pathName of the directory to pre-configure for storing the queue
     * @return a new {@link SingleChronicleQueueBuilder} that will
     * be pre-configured to use files located in the directory named by the
     * provided {@code pathName}
     * @throws NullPointerException if the provided {@code pathName} is {@code null}.
     */
    @NotNull
    static SingleChronicleQueueBuilder singleBuilder(@NotNull final String pathName) {
        return SingleChronicleQueueBuilder.binary(pathName);
    }

    /**
     * Creates and returns a new {@link SingleChronicleQueueBuilder} that will
     * be pre-configured to use files located in the directory of the
     * provided {@code path}.
     *
     * @param path of the directory to pre-configure for storing the queue
     * @return a new {@link SingleChronicleQueueBuilder} that will
     * be pre-configured to use files located in the directory named by the
     * provided {@code pathName}
     * @throws NullPointerException if the provided {@code path} is {@code null}.
     */
    @NotNull
    static SingleChronicleQueueBuilder singleBuilder(@NotNull final File path) {
        return SingleChronicleQueueBuilder.binary(path);
    }

    /**
     * Creates and returns a new {@link SingleChronicleQueueBuilder} that will
     * be pre-configured to use files located in the directory of the
     * provided {@code path}.
     *
     * @param path of the directory to pre-configure for storing the queue
     * @return a new {@link SingleChronicleQueueBuilder} that will
     * be pre-configured to use files located in the directory named by the
     * provided {@code pathName}
     * @throws NullPointerException if the provided {@code path} is {@code null}.
     */
    @NotNull
    static SingleChronicleQueueBuilder singleBuilder(@NotNull final Path path) {
        return SingleChronicleQueueBuilder.binary(path);
    }

    /**
     * Creates and returns a new ExcerptTailer for this ChronicleQueue.
     * <b>
     * A Tailer is <em>NOT thread-safe</em>. A Tailer can be created by one Thread and might be used by at most one other Thread.
     * Sharing a Tailer across threads is unsafe and will inevitably lead to errors and unspecified behaviour.
     * </b>
     * <p>
     * The tailer is created at the start, so unless you are using named tailers,
     * this method is the same as calling {@link #createTailer(String)}{@code .toStart()}
     *
     * @return a new ExcerptTailer to read sequentially.
     * @see #createTailer(String)
     */
    @NotNull
    ExcerptTailer createTailer();

    /**
     * Creates and returns a new ExcerptTailer for this ChronicleQueue with the given unique {@code id}.
     * <p>
     * The id is used to persistently store the latest index for the Tailer. Any new Tailer with
     * a previously used id will continue where the old one left off.
     * <b>
     * A Tailer is <em>NOT thread-safe</em>. A Tailer can be created by one Thread and might be used by at most one other Thread.
     * Sharing a Tailer across threads is unsafe and will inevitably lead to errors and unspecified behaviour.
     * </b>
     * <p>
     * If the provided {@code id} is {@code null}, the Tailer will be unnamed and this is
     * equivalent to invoking {@link #createTailer()}.
     *
     * <p>
     * Creating a new named tailer requires writable checkpoint metadata. Use an unnamed tailer when reading without a persistent checkpoint.
     *
     * @param id unique id for a tailer which uses to track where it was up to
     * @return a new ExcerptTailer for this ChronicleQueue with the given unique {@code id}
     * @throws net.openhft.chronicle.core.io.ClosedIllegalStateException                if required resources are closed
     * @throws IllegalStateException if a read-only queue would need to create checkpoint metadata for this name
     * @throws net.openhft.chronicle.queue.impl.single.NamedTailerNotAvailableException if named tailer is not available
     * @see #createTailer()
     */
    @NotNull
    default ExcerptTailer createTailer(String id) {
        throw new UnsupportedOperationException("not currently supported in this implementation.");
    }

    default LongValue indexForId(String id) {
        throw new UnsupportedOperationException("Not supported");
    }

    /**
     * Creates and returns a new ExcerptAppender for this ChronicleQueue
     * <p>
     * An Appender can be used to store new excerpts sequentially to the queue.
     * <p>
     * <b>
     * An Appender is <em>NOT thread-safe</em>, concurrent use of an Appender by multiple threads is unsafe
     * and will inevitably lead to errors and unspecified behaviour.
     * </b>
     * <p>
     * This method creates a new Appender on each call, it is up to the caller to manage the lifecycle of the
     * returned Appender
     *
     * @return Returns a new ExcerptAppender for this ChronicleQueue
     */
    @NotNull
    ExcerptAppender createAppender();

    /**
     * Returns the lowest valid index available for this ChronicleQueue, or {@link Long#MAX_VALUE}
     * if no such index exists.
     *
     * @return the lowest valid index available for this ChronicleQueue, or {@link Long#MAX_VALUE}
     * if no such index exists
     */
    long firstIndex();

    /**
     * Returns the index of the last non-metadata excerpt written to this ChronicleQueue,
     * or -1 if the queue is empty.
     * <p>
     * The value returned by this method will not be reliable in the event the queue
     * is being written to concurrently, as subsequent excerpts may have been written
     * by the time it is returned.
     *
     * @return The highest non-metadata index available for this ChronicleQueue, or -1 if
     * the queue is empty
     */
    long lastIndex();

    /**
     * Returns the {@link WireType} used for this ChronicleQueue.
     * <p>
     * For example, the WireType could be WireTypes.TEXT or WireTypes.BINARY.
     *
     * @return Returns the wire type used for this ChronicleQueue
     * @see WireType
     */
    @NotNull
    WireType wireType();

    /**
     * Removes all the excerpts in the current ChronicleQueue.
     */
    void clear();

    /**
     * Returns the base directory where ChronicleQueue stores its data.
     *
     * @return the base directory where ChronicleQueue stores its data
     */
    @NotNull
    File file();

    /**
     * Returns the absolute path of the base directory where ChronicleQueue stores its data.
     * <p>
     * This value might be cached, as getAbsolutePath is expensive
     *
     * @return the absolute path of the base directory where ChronicleQueue stores its data
     */
    @NotNull
    default String fileAbsolutePath() {
        return file().getAbsolutePath();
    }

    /**
     * Creates and returns a new String representation of this ChronicleQueue in YAML-format.
     *
     * @return a new String representation of this ChronicleQueue in YAML-format
     */
    @NotNull
    String dump();

    /**
     * Dumps a representation of this ChronicleQueue to the provided {@code writer} in YAML-format.
     * Dumping will be made from the provided (@code fromIndex) (inclusive) to the provided
     * {@code toIndex} (inclusive).
     *
     * @param writer    to write to
     * @param fromIndex first index (inclusive)
     * @param toIndex   last index  (inclusive)
     * @throws NullPointerException if the provided {@code writer} is {@code null}
     */
    void dump(Writer writer, long fromIndex, long toIndex);

    /**
     * Dumps a representation of this ChronicleQueue to the provided {@code stream} in YAML-format.
     * Dumping will be made from the provided (@code fromIndex) (inclusive) to the provided
     * {@code toIndex} (inclusive).
     *
     * @param stream    to write to
     * @param fromIndex first index (inclusive)
     * @param toIndex   last index  (inclusive)
     * @throws NullPointerException if the provided {@code writer} is {@code null}
     */
    default void dump(@NotNull OutputStream stream, long fromIndex, long toIndex) {
        dump(new OutputStreamWriter(stream, StandardCharsets.UTF_8), fromIndex, toIndex);
    }

    /**
     * Returns the source id. Source is used to identify the queue in {@link net.openhft.chronicle.wire.MessageHistory}
     * <p>
     * The source id is non-negative.
     *
     * @return the source id
     */
    int sourceId();

    /**
     * Creates and returns a new writer proxy for the given interface {@code tclass} and the given {@code additional }
     * interfaces.
     * <p>
     * When methods are invoked on the returned T object, messages will be put in the queue.
     * <b>
     * A method writer is <em>NOT thread-safe</em> and, in addition to that, confined to be used <em>by the creating thread only.</em>.
     * Sharing a method writer across threads is unsafe and will inevitably lead to errors and unspecified behaviour.
     * </b>
     *
     * @param tClass     of the main interface to be implemented
     * @param additional interfaces to be implemented
     * @param <T>        type parameter of the main interface
     * @return a new proxy for the given interface {@code tclass} and the given {@code additional }
     * interfaces
     * @throws NullPointerException if any of the provided parameters are {@code null}.
     */
    @NotNull
    default <T> T methodWriter(@NotNull final Class<T> tClass, Class<?>... additional) {
        VanillaMethodWriterBuilder<T> builder = methodWriterBuilder(tClass);
        Stream.of(additional).forEach(builder::addInterface);
        return builder.build();
    }

    /**
     * Creates and returns a new writer proxy for the given interface {@code tclass}.
     * <p>
     * When methods are invoked on the returned T object, messages will be put in the queue.
     * <p>
     * <b>
     * A method writer is <em>NOT thread-safe</em> and, in addition to that, confined to be used <em>by the creating thread only.</em>.
     * Sharing a method writer across threads is unsafe and will inevitably lead to errors and unspecified behaviour.
     * </b>
     *
     * @param tClass of the main interface to be implemented
     * @param <T>    type parameter of the main interface
     * @return a new proxy for the given interface {@code tclass}
     * @throws NullPointerException if the provided parameter is {@code null}.
     */
    @NotNull
    default <T> VanillaMethodWriterBuilder<T> methodWriterBuilder(@NotNull final Class<T> tClass) {
        Supplier<MarshallableOut> marshallableOutSupplier = () -> acquireThreadLocalAppender(this);
        VanillaMethodWriterBuilder<T> builder = new VanillaMethodWriterBuilder<>(tClass,
                wireType(),
                () -> new BinaryMethodWriterInvocationHandler(tClass, false, marshallableOutSupplier));
        builder.marshallableOutSupplier(marshallableOutSupplier);
        return builder;
    }

    /**
     * Returns the {@link RollCycle} for this ChronicleQueue.
     *
     * @return the {@link RollCycle} for this ChronicleQueue
     * @see RollCycle
     */
    @NotNull
    RollCycle rollCycle();

    /**
     * Returns the {@link TimeProvider} for this ChronicleQueue.
     *
     * @return the {@link TimeProvider} for this ChronicleQueue
     * @see TimeProvider
     */
    TimeProvider time();

    /**
     * Returns the Delta Checkpoint Interval for this ChronicleQueue.
     * <p>
     * The value returned is always a power of two.
     *
     * @return the Delta Checkpoint Interval for this ChronicleQueue
     */
    @Deprecated(/* to be removed in x.29 */)
    default int deltaCheckpointInterval() {
        return 64;
    }

    /**
     * Returns the last index that was replicated to a remote host. If no
     * such index exists, returns -1.
     * <p>
     * This method is only applicable for replicating queues.
     *
     * @return the last index that was replicated to a remote host
     */
    default long lastIndexReplicated() {
        return -1;
    }

    /**
     * Returns the highest index that at least one remote host has acknowledged. With more than
     * one remote host, other hosts can be behind this index. Returns -1 if no remote host has
     * acknowledged an index.
     * <p>
     * This method is only applicable for replicating queues.
     *
     * @return the highest index that at least one remote host has acknowledged, or -1
     */
    default long lastAcknowledgedIndexReplicated() {
        return -1;
    }

    /**
     * Returns the last index that was msync-ed to disk. If no
     * such index exists, returns -1.
     *
     * @return the last index that was msync-ed to disk
     */
    default long lastIndexMSynced() {
        return -1;
    }

    /**
     * Returns the highest queue index for which a sync has been requested on this queue instance.
     * This watermark advances before the underlying sync call completes and is tracked separately
     * from {@link #lastConfirmedSyncIndex()}. Returns {@code -1} if no sync has been requested.
     *
     * @return the highest index for which sync was requested, or {@code -1}
     */
    default long lastRequestedSyncIndex() {
        return -1;
    }

    /**
     * Returns the byte position in the cycle store corresponding to {@link #lastRequestedSyncIndex()}.
     * Returns {@code -1} if no sync has been requested.
     *
     * @return the last requested sync byte position, or {@code -1}
     */
    default long lastRequestedSyncPosition() {
        return -1;
    }

    /**
     * Returns the highest queue index for which a synchronous durable sync ({@code SyncMode.SYNC})
     * has completed cleanly. This watermark never advances for {@code SyncMode.NONE},
     * {@code SyncMode.ASYNC}, in-flight syncs, or failed sync calls. Returns {@code -1} if no
     * synchronous sync has completed.
     *
     * @return the highest durably synced index, or {@code -1}
     */
    default long lastConfirmedSyncIndex() {
        return -1;
    }

    /**
     * Returns the byte position in the cycle store corresponding to {@link #lastConfirmedSyncIndex()}.
     * Returns {@code -1} if no synchronous sync has completed.
     *
     * @return the last confirmed durable sync byte position, or {@code -1}
     */
    default long lastConfirmedSyncPosition() {
        return -1;
    }

    /**
     * Sets the last index that has been sent to a remote host.
     *
     * @param lastIndex last index that has been sent to the remote host.
     * @see #lastIndexReplicated()
     */
    void lastIndexReplicated(long lastIndex);

    /**
     * Records an index that a remote host has acknowledged. The stored value only increases, so a
     * value lower than the current value is ignored.
     *
     * @param lastAcknowledgedIndexReplicated an index that a remote host has acknowledged
     * @see #lastAcknowledgedIndexReplicated()
     */
    void lastAcknowledgedIndexReplicated(long lastAcknowledgedIndexReplicated);

    /**
     * Sets the last index that was mysync-ed to disk
     *
     * @param lastIndexMSynced last msync-ed index
     * @see #lastIndexMSynced()
     */
    default void lastIndexMSynced(long lastIndexMSynced) {
        throw new UnsupportedOperationException();
    }

    //! TableDirectoryListingTest#refreshRejectsMissingPublishedMaximum demonstrates why refresh may incorporate
    //! removal of closed historical rolls but must reject removal of the published current roll.
    /**
     * Refreshes this ChronicleQueue's cached view of its roll files.
     * <p>
     * Invoke this method after deleting closed historical {@code .cq4} roll files. The highest published roll
     * (normally the current roll) must remain while Queue metadata remains; deleting it is unsupported. A writable
     * Queue detects that inconsistency when it refreshes, opens, or transitions to the missing roll, rather than
     * performing a filesystem lookup for every append to an already-open mapped roll.
     * <p>
     * Check retention before removing a file. A file-release callback can occur while the
     * current cycle is still being written or another reader still needs it.
     * <p>
     * To replace a Queue, close every instance and delete the complete Queue directory, including its metadata,
     * before creating the replacement.
     *
     * @throws IllegalStateException if the highest published roll is missing while Queue metadata remains
     */
    void refreshDirectoryListing();

    /**
     * Creates and returns a new String representation of this ChronicleQueue's last header in YAML-format.
     *
     * @return a new String representation of this ChronicleQueue's last header in YAML-format
     */
    @NotNull
    String dumpLastHeader();

    /**
     * Creates a pretoucher which can be called from another thread to pre-load pages into the page cache.
     * <p>Enterprise Queue only
     *
     * @return pretoucher
     * @throws UnsupportedOperationException if Chronicle Queue Enterprise is not available
     */
    default Pretoucher createPretoucher() {
        return PretouchUtil.createPretoucher(this);
    }

    default EventHandler createPretoucherEventHandler() {
        return PretouchUtil.createEventHandler(this);
    }

    /**
     * Await for async operations to complete.
     * <p>Enterprise Queue only
     *
     * @return success
     */
    default boolean awaitAsync() {
        return true;
    }

    /**
     * Create non-async tailer.
     * <p>Enterprise Queue only
     *
     * @return tailer
     */
    default ExcerptTailer nonAsyncTailer() {
        return createTailer();
    }
}
