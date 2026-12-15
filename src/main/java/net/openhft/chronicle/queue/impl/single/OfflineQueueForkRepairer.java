/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.Bytes;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.time.SystemTimeProvider;
import net.openhft.chronicle.core.values.LongValue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.RollCycle;
import net.openhft.chronicle.queue.impl.TableStore;
import net.openhft.chronicle.wire.DocumentContext;
import org.jetbrains.annotations.NotNull;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;

import static net.openhft.chronicle.queue.impl.single.DirectoryListing.UNSET_CYCLE;

/**
 * QUEUE-205 (HIGH-5): restartable, offline cross-roll fork repair for a quiesced queue directory.
 * <p>
 * A former primary that wrote un-replicated records (possibly across a roll, {@code C -> C+1}) must be cut back to a
 * certified common prefix ending at {@code inclusiveForkIndex} before it can rejoin as a replication sink. The repair:
 * <ol>
 *     <li>records a durable repair-intent marker ({@value #INTENT_FILE}) holding every decision, so a crash at any
 *     later step resumes deterministically via {@link #resumePending(File)};</li>
 *     <li>quarantines every {@code .cq4} cycle file {@code > toCycle(inclusiveForkIndex)} into
 *     {@code <queueDir>.quarantine/term-<termEpoch>/} (never deleting history);</li>
 *     <li>rewrites the {@code metadata.cq4t} {@code TableDirectoryListing} min/max bounds and increments
 *     {@code listing.modCount}, so reopening after quarantining a published {@code C+1} succeeds;</li>
 *     <li>rebuilds the fork cycle's indexed data excerpts {@code [0 .. toSequence(inclusiveForkIndex)]} in a sibling
 *     staging directory with the stock exact-index writer (restoring {@code SCQIndexing} sparse index entries,
 *     {@code writePosition} and an open, un-sealed tail so the new primary's records can continue in that cycle), verifies
 *     them byte-for-byte, then swaps the rebuilt cycle in, keeping the pre-repair cycle file in quarantine;</li>
 *     <li>rewinds replication cursors, named tailers and the EOF-normalisation cursor to the fork boundary.</li>
 * </ol>
 * Acquires an exclusive advisory OS {@link java.nio.channels.FileLock} ({@code fork-repair.lock}) for the entire repair
 * or resume lifecycle, checks that no live process holds the queue write lock during planning, and blocks subsequent
 * {@link SingleChronicleQueueBuilder#build()} opens while {@value #INTENT_FILE} is present.
 */
public final class OfflineQueueForkRepairer {

    /** Durable repair-intent marker inside the queue directory. */
    public static final String INTENT_FILE = "fork-repair.intent";
    /** Sibling quarantine directory suffix ({@code <queueDir>.quarantine}). */
    public static final String QUARANTINE_SUFFIX = ".quarantine";
    /** Suffix of the original fork-cycle file preserved in quarantine. */
    public static final String PRE_REPAIR_SUFFIX = ".pre-repair";
    /** Named tailer index keys in {@code metadata.cq4t}. */
    public static final String NAMED_TAILER_PREFIX = "index.";
    /** Replication/sync cursors rewound to {@code <= inclusiveForkIndex} by default. */
    public static final List<String> DEFAULT_INDEX_KEYS = Collections.unmodifiableList(Arrays.asList(
            "chronicle.lastIndexReplicated",
            "chronicle.lastAcknowledgedIndexReplicated",
            "chronicle.lastIndexMSynced"));
    /** Cycle cursors rewound to {@code <= toCycle(inclusiveForkIndex)} by default. */
    public static final List<String> DEFAULT_CYCLE_KEYS = Collections.singletonList("normalisedEOFsTo");

    private static final String STAGING_DIR = "staging";
    private static final String REPAIR_LOCK_FILE = "fork-repair.lock";
    private static final ThreadLocal<Boolean> ALLOW_PENDING_REPAIR_OPEN = ThreadLocal.withInitial(() -> Boolean.FALSE);

    static boolean isPendingRepairOpenAllowed() {
        return Boolean.TRUE.equals(ALLOW_PENDING_REPAIR_OPEN.get());
    }

    /** Persisted phases, in order. Each later phase implies every earlier one completed durably. */
    public enum Phase {
        INTENT_RECORDED,
        CYCLES_QUARANTINED,
        LISTING_BOUNDS_REWRITTEN,
        FORK_CYCLE_STAGED,
        FORK_CYCLE_SWAPPED,
        TABLE_KEYS_REWOUND,
        COMPLETE
    }

    /** Thrown by the test-only fault injector to emulate a process crash after a phase was persisted. */
    public static final class SimulatedCrashException extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final Phase phase;

        SimulatedCrashException(Phase phase) {
            super("Simulated crash after repair phase " + phase);
            this.phase = phase;
        }

        public Phase phase() {
            return phase;
        }
    }

    /** Outcome of a completed repair. */
    public static final class RepairResult {
        private final File queueDir;
        private final long inclusiveForkIndex;
        private final int forkCycle;
        private final List<File> quarantinedFiles;
        private final File preRepairForkCycleFile;
        private final long retainedRecordsInForkCycle;
        private final Map<String, Long> rewoundKeys;
        private final boolean resumed;

        RepairResult(File queueDir, long inclusiveForkIndex, int forkCycle, List<File> quarantinedFiles,
                     File preRepairForkCycleFile, long retainedRecordsInForkCycle, Map<String, Long> rewoundKeys,
                     boolean resumed) {
            this.queueDir = queueDir;
            this.inclusiveForkIndex = inclusiveForkIndex;
            this.forkCycle = forkCycle;
            this.quarantinedFiles = Collections.unmodifiableList(new ArrayList<>(quarantinedFiles));
            this.preRepairForkCycleFile = preRepairForkCycleFile;
            this.retainedRecordsInForkCycle = retainedRecordsInForkCycle;
            this.rewoundKeys = Collections.unmodifiableMap(new LinkedHashMap<>(rewoundKeys));
            this.resumed = resumed;
        }

        public File queueDir() {
            return queueDir;
        }

        public long inclusiveForkIndex() {
            return inclusiveForkIndex;
        }

        /** @return the fork cycle, or {@link DirectoryListing#UNSET_CYCLE} when no common record exists */
        public int forkCycle() {
            return forkCycle;
        }

        /** @return quarantined higher-cycle files at their quarantine location */
        public List<File> quarantinedFiles() {
            return quarantinedFiles;
        }

        /** @return the original fork-cycle file preserved in quarantine, or null when no fork cycle was rebuilt */
        public File preRepairForkCycleFile() {
            return preRepairForkCycleFile;
        }

        public long retainedRecordsInForkCycle() {
            return retainedRecordsInForkCycle;
        }

        /** @return metadata.cq4t keys whose values were rewound, with their new values */
        public Map<String, Long> rewoundKeys() {
            return rewoundKeys;
        }

        /** @return true if this result completed a repair interrupted by a crash */
        public boolean resumed() {
            return resumed;
        }

        @Override
        public String toString() {
            return "RepairResult{queueDir=" + queueDir + ", inclusiveForkIndex=0x" + Long.toHexString(inclusiveForkIndex)
                    + ", forkCycle=" + forkCycle + ", quarantined=" + quarantinedFiles
                    + ", retainedRecordsInForkCycle=" + retainedRecordsInForkCycle + ", rewoundKeys=" + rewoundKeys
                    + ", resumed=" + resumed + '}';
        }
    }

    /** Fluent configuration of a repair. */
    public static final class Builder {
        private final File queueDir;
        private Long inclusiveForkIndex;
        private long termEpoch = 0;
        private final Set<String> indexKeys = new LinkedHashSet<>(DEFAULT_INDEX_KEYS);
        private final Set<String> cycleKeys = new LinkedHashSet<>(DEFAULT_CYCLE_KEYS);
        private final Set<String> clearKeys = new LinkedHashSet<>();
        private final Set<String> nextIndexPrefixes = new LinkedHashSet<>(Collections.singletonList(NAMED_TAILER_PREFIX));
        private Phase crashAfter;

        Builder(File queueDir) {
            this.queueDir = queueDir.getAbsoluteFile();
        }

        /**
         * @param inclusiveForkIndex last index of the certified common prefix, or -1 if no record is common
         */
        public Builder inclusiveForkIndex(long inclusiveForkIndex) {
            if (inclusiveForkIndex < -1)
                throw new IllegalArgumentException("inclusiveForkIndex must be >= -1: " + inclusiveForkIndex);
            this.inclusiveForkIndex = inclusiveForkIndex;
            return this;
        }

        /** @param termEpoch the granted term the repair is performed under (names the quarantine sub-directory) */
        public Builder termEpoch(long termEpoch) {
            if (termEpoch < 0)
                throw new IllegalArgumentException("termEpoch must be >= 0");
            this.termEpoch = termEpoch;
            return this;
        }

        /** Additional metadata keys holding a queue index to rewind to {@code <= inclusiveForkIndex}. */
        public Builder rewindIndexKeys(String... keys) {
            indexKeys.addAll(Arrays.asList(keys));
            return this;
        }

        /** Metadata keys reset to {@code -1} on completion (for example a persisted divergence halt marker). */
        public Builder clearKeys(String... keys) {
            clearKeys.addAll(Arrays.asList(keys));
            return this;
        }

        /** Test-only fault injection hook; not intended for production callers. */
        public Builder crashAfter(Phase phase) {
            this.crashAfter = phase;
            return this;
        }

        /** Runs the repair to completion (or resumes a pending one for the same fork index). */
        public RepairResult repair() {
            if (inclusiveForkIndex == null)
                throw new IllegalStateException("inclusiveForkIndex not set");
            return withDirectoryLock(queueDir, () -> {
                final File intent = new File(queueDir, INTENT_FILE);
                if (intent.isFile()) {
                    final Intent pending = Intent.load(intent);
                    pending.queueDir = queueDir;
                    if (pending.inclusiveForkIndex != inclusiveForkIndex || pending.termEpoch != termEpoch)
                        throw new IllegalStateException("A different fork repair is pending for " + queueDir
                                + " (forkIndex=0x" + Long.toHexString(pending.inclusiveForkIndex) + ", term="
                                + pending.termEpoch + "); resume it first");
                    return new OfflineQueueForkRepairer(pending, crashAfter, true).run();
                }
                final Intent fresh = Intent.plan(queueDir, inclusiveForkIndex, termEpoch, indexKeys, cycleKeys,
                        clearKeys, nextIndexPrefixes);
                fresh.store(intent);
                fsyncDirectory(queueDir);
                final OfflineQueueForkRepairer repairer = new OfflineQueueForkRepairer(fresh, crashAfter, false);
                repairer.maybeCrash(Phase.INTENT_RECORDED);
                return repairer.run();
            });
        }
    }

    private final Intent intent;
    private final Phase crashAfter;
    private final boolean resumed;

    private OfflineQueueForkRepairer(Intent intent, Phase crashAfter, boolean resumed) {
        this.intent = intent;
        this.crashAfter = crashAfter;
        this.resumed = resumed;
    }

    /**
     * @param queueDir the quiesced queue directory to repair
     * @return a builder for the repair
     */
    @NotNull
    public static Builder forQueue(@NotNull File queueDir) {
        return new Builder(queueDir);
    }

    /** @return true if a repair intent marker is present (the queue must not be opened until it is resumed) */
    public static boolean hasPendingRepair(@NotNull File queueDir) {
        return new File(queueDir, INTENT_FILE).isFile();
    }

    /**
     * Resumes an interrupted repair from its durable intent marker.
     *
     * @param queueDir the quiesced queue directory
     * @return the completed repair result
     * @throws IllegalStateException if no repair is pending
     */
    @NotNull
    public static RepairResult resumePending(@NotNull File queueDir) {
        final File absDir = queueDir.getAbsoluteFile();
        return withDirectoryLock(absDir, () -> {
            final File intentFile = new File(absDir, INTENT_FILE);
            if (!intentFile.isFile())
                throw new IllegalStateException("No pending fork repair for " + queueDir);
            final Intent intent = Intent.load(intentFile);
            // Always operate on the caller-supplied directory so restored/relocated queues resume safely.
            intent.queueDir = absDir;
            return new OfflineQueueForkRepairer(intent, null, true).run();
        });
    }

    /** @return the quarantine directory used for {@code termEpoch} */
    @NotNull
    public static File quarantineDir(@NotNull File queueDir, long termEpoch) {
        return resolveQuarantineDir(queueDir, termEpoch, "term-" + termEpoch);
    }

    @NotNull
    private static File resolveQuarantineDir(@NotNull File queueDir, long termEpoch, String subdir) {
        final File abs = queueDir.getAbsoluteFile();
        final String resolved = (subdir == null || subdir.isEmpty()) ? ("term-" + termEpoch) : subdir;
        return new File(new File(abs.getParentFile(), abs.getName() + QUARANTINE_SUFFIX), resolved);
    }

    private interface LockedAction<R> {
        R run();
    }

    private static <R> R withDirectoryLock(File queueDir, LockedAction<R> action) {
        if (!queueDir.isDirectory())
            throw new IllegalStateException("Queue directory does not exist: " + queueDir);
        final File lockFile = new File(queueDir, REPAIR_LOCK_FILE);
        try (FileChannel ch = FileChannel.open(lockFile.toPath(),
                StandardOpenOption.CREATE, StandardOpenOption.WRITE);
             java.nio.channels.FileLock lock = ch.tryLock()) {
            if (lock == null)
                throw new IllegalStateException("Another OfflineQueueForkRepairer holds " + lockFile);
            final Boolean prev = ALLOW_PENDING_REPAIR_OPEN.get();
            ALLOW_PENDING_REPAIR_OPEN.set(Boolean.TRUE);
            try {
                return action.run();
            } finally {
                ALLOW_PENDING_REPAIR_OPEN.set(prev);
                //! A failed or interrupted repair also closes queues asynchronously. Finish those releases before returning
                //! control to callers that may relocate the offline directory; success-only cleanup misses crash recovery.
                //! pendingIntentBlocksNormalQueueOpenAndResumesOnRelocatedDirectory covers the exceptional exit.
                BackgroundResourceReleaser.releasePendingResources();
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private RepairResult run() {
        //! Planning closes its queue, but Windows cannot quarantine a file until its deferred unmap completes.
        //! Waiting for GC or retrying the move leaves repair dependent on background-thread scheduling.
        //! OfflineQueueForkRepairTest.repeatedRepairUnderDefaultTermZeroAvoidsQuarantineCollisions exercises this boundary.
        BackgroundResourceReleaser.releasePendingResources();
        final File queueDir = intent.queueDir;
        final File quarantine = resolveQuarantineDir(queueDir, intent.termEpoch, intent.quarantineSubdir);
        final File intentFile = new File(queueDir, INTENT_FILE);
        try {
            Files.createDirectories(quarantine.toPath());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }

        if (intent.phase.compareTo(Phase.CYCLES_QUARANTINED) < 0) {
            for (String name : intent.quarantineFiles)
                moveIdempotent(new File(queueDir, name), new File(quarantine, name));
            fsyncDirectory(queueDir);
            fsyncDirectory(quarantine);
            advance(intentFile, Phase.CYCLES_QUARANTINED);
        }

        if (intent.phase.compareTo(Phase.LISTING_BOUNDS_REWRITTEN) < 0) {
            withMetaStore(queueDir, metaStore -> {
                final TableDirectoryListing listing = new TableDirectoryListing(metaStore, queueDir.toPath(),
                        name -> {
                            throw new UnsupportedOperationException("offline repair does not scan");
                        }, SystemTimeProvider.INSTANCE);
                try {
                    listing.init();
                    listing.repairBoundsAfterOfflineFork(intent.retainedMinCycle, intent.retainedMaxCycle);
                } finally {
                    listing.close();
                }
                return null;
            });
            advance(intentFile, Phase.LISTING_BOUNDS_REWRITTEN);
        }

        final File staging = new File(quarantine, STAGING_DIR);
        if (intent.phase.compareTo(Phase.FORK_CYCLE_STAGED) < 0) {
            if (intent.forkCycleFile != null) {
                intent.stagedFile = stageForkCycle(queueDir, staging);
            }
            advance(intentFile, Phase.FORK_CYCLE_STAGED);
        }

        File preRepair = null;
        if (intent.forkCycleFile != null)
            preRepair = new File(quarantine, intent.forkCycleFile + PRE_REPAIR_SUFFIX);
        if (intent.phase.compareTo(Phase.FORK_CYCLE_SWAPPED) < 0) {
            if (intent.forkCycleFile != null) {
                final File active = new File(queueDir, intent.forkCycleFile);
                final File staged = new File(staging, intent.stagedFile);
                if (staged.isFile()) {
                    if (active.isFile() && !preRepair.isFile())
                        moveIdempotent(active, preRepair);
                    fsyncDirectory(quarantine);
                    moveIdempotentReplace(staged, active);
                    fsyncDirectory(queueDir);
                } else if (!(active.isFile() && preRepair.isFile())) {
                    throw new IllegalStateException("Fork repair swap cannot resume: staged=" + staged + " active="
                            + active + " preRepair=" + preRepair);
                }
            }
            advance(intentFile, Phase.FORK_CYCLE_SWAPPED);
        }

        final Map<String, Long> rewound = new TreeMap<>();
        if (intent.phase.compareTo(Phase.TABLE_KEYS_REWOUND) < 0) {
            withMetaStore(queueDir, metaStore -> {
                rewindKeys(metaStore, rewound);
                return null;
            });
            advance(intentFile, Phase.TABLE_KEYS_REWOUND);
        }

        // COMPLETE: discard staging, keep quarantine for audit, then remove the marker last.
        //! Closed staging/metadata stores must finish releasing before recursive cleanup or a caller relocates the directory.
        //! Closing only the Java owners leaves Windows mappings live; the crash/resume and relocated-directory tests cover this.
        BackgroundResourceReleaser.releasePendingResources();
        deleteRecursively(staging);
        advance(intentFile, Phase.COMPLETE);
        try {
            Files.deleteIfExists(intentFile.toPath());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        fsyncDirectory(queueDir);

        final List<File> quarantined = new ArrayList<>();
        for (String name : intent.quarantineFiles)
            quarantined.add(new File(quarantine, name));
        final long retained = intent.forkCycle == UNSET_CYCLE ? 0
                : intent.rollCycle.toSequenceNumber(intent.inclusiveForkIndex) + 1;
        final RepairResult result = new RepairResult(queueDir, intent.inclusiveForkIndex, intent.forkCycle, quarantined,
                preRepair, retained, rewound, resumed);
        Jvm.startup().on(OfflineQueueForkRepairer.class, "Offline fork repair complete: " + result);
        return result;
    }

    private String stageForkCycle(File queueDir, File staging) {
        deleteRecursively(staging);
        final long forkIndex = intent.inclusiveForkIndex;
        final int forkCycle = intent.forkCycle;
        final RollCycle rollCycle = intent.rollCycle;
        final long firstIndex = rollCycle.toIndex(forkCycle, 0);
        long copied = 0;
        try (SingleChronicleQueue source = SingleChronicleQueueBuilder.binary(queueDir).readOnly(true).build()) {
            final int indexCount;
            final int indexSpacing;
            try (SingleChronicleQueueStore store = source.storeForCycle(forkCycle, source.epoch(), false, null)) {
                if (store == null)
                    throw new IllegalStateException("Fork cycle " + forkCycle + " is missing from " + queueDir);
                indexCount = store.indexing.indexCount();
                indexSpacing = store.indexing.indexSpacing();
            }
            try (SingleChronicleQueue target = SingleChronicleQueueBuilder.binary(staging)
                    .rollCycle(source.rollCycle())
                    .epoch(source.epoch())
                    .wireType(source.wireType())
                    .indexCount(indexCount)
                    .indexSpacing(indexSpacing)
                    .build();
                 ExcerptTailer tailer = source.createTailer();
                 ExcerptAppender appender = target.createAppender()) {
                if (!tailer.moveToIndex(firstIndex))
                    throw new IllegalStateException("Cannot position at first index 0x" + Long.toHexString(firstIndex)
                            + " of fork cycle " + forkCycle);
                for (long expected = firstIndex; expected <= forkIndex; expected++) {
                    try (DocumentContext dc = tailer.readingDocument()) {
                        if (!dc.isPresent() || dc.index() != expected)
                            throw new IllegalStateException("Fork cycle record 0x" + Long.toHexString(expected)
                                    + " is absent (found " + (dc.isPresent() ? "0x" + Long.toHexString(dc.index()) : "none") + ")");
                        ((InternalAppender) appender).writeBytes(expected, dc.wire().bytes());
                        copied++;
                    }
                }
            }
        }
        // Verify staged content byte-for-byte against the source prefix before the swap is allowed.
        final String stagedName = verifyStaged(queueDir, staging, firstIndex, forkIndex);
        //! Verification opens both files that the next phase swaps. Close alone schedules their unmaps asynchronously.
        //! Drain those releases before renaming; repeatedRepairUnderDefaultTermZeroAvoidsQuarantineCollisions fails without it.
        BackgroundResourceReleaser.releasePendingResources();
        Jvm.startup().on(OfflineQueueForkRepairer.class, "Staged fork cycle " + forkCycle + " with " + copied
                + " records up to 0x" + Long.toHexString(forkIndex) + " as " + stagedName);
        return stagedName;
    }

    private String verifyStaged(File queueDir, File staging, long firstIndex, long forkIndex) {
        String stagedName = null;
        try (SingleChronicleQueue source = SingleChronicleQueueBuilder.binary(queueDir).readOnly(true).build();
             SingleChronicleQueue staged = SingleChronicleQueueBuilder.binary(staging).readOnly(true).build();
             ExcerptTailer s = source.createTailer();
             ExcerptTailer t = staged.createTailer()) {
            final File[] files = staging.listFiles((d, n) -> n.endsWith(SingleChronicleQueue.SUFFIX));
            if (files != null)
                for (File f : files)
                    if (staged.cycleForRepairFile(f) == intent.forkCycle)
                        stagedName = f.getName();
            if (stagedName == null)
                throw new IllegalStateException("Staging produced no file for cycle " + intent.forkCycle);
            if (!s.moveToIndex(firstIndex) || !t.moveToIndex(firstIndex))
                throw new IllegalStateException("Cannot position staged verification at 0x" + Long.toHexString(firstIndex));
            for (long idx = firstIndex; idx <= forkIndex; idx++) {
                try (DocumentContext a = s.readingDocument(); DocumentContext b = t.readingDocument()) {
                    if (!a.isPresent() || !b.isPresent() || a.index() != idx || b.index() != idx)
                        throw new IllegalStateException("Staged verification lost record 0x" + Long.toHexString(idx));
                    final Bytes<?> ab = a.wire().bytes();
                    final Bytes<?> bb = b.wire().bytes();
                    if (ab.readRemaining() != bb.readRemaining() || !ab.equalBytes(bb, ab.readRemaining()))
                        throw new IllegalStateException("Staged record differs at 0x" + Long.toHexString(idx));
                }
            }
            try (DocumentContext extra = t.readingDocument()) {
                if (extra.isPresent())
                    throw new IllegalStateException("Staged fork cycle has a record beyond the fork index");
            }
        }
        return stagedName;
    }

    private void rewindKeys(TableStore<SCQMeta> metaStore, Map<String, Long> rewound) {
        final List<String> keys = new ArrayList<>();
        metaStore.forEachKey(keys, (acc, key, value) -> acc.add(key.toString()));
        final long forkIndex = intent.inclusiveForkIndex;
        final long nextIndex = forkIndex + 1;
        final long forkCycle = intent.forkCycle == UNSET_CYCLE ? 0 : intent.forkCycle;
        metaStore.doWithExclusiveLock(ts -> {
            for (String key : keys) {
                final Long limit;
                final boolean clear = intent.clearKeys.contains(key);
                if (clear)
                    limit = null;
                else if (intent.indexKeys.contains(key))
                    limit = forkIndex;
                else if (intent.cycleKeys.contains(key))
                    limit = forkCycle;
                else if (startsWithAny(key, intent.nextIndexPrefixes))
                    limit = nextIndex == 0 ? 0L : nextIndex;
                else
                    continue;
                final LongValue value = ts.acquireValueFor(key);
                try {
                    final long current = value.getVolatileValue();
                    if (clear) {
                        if (current != -1) {
                            value.setOrderedValue(-1);
                            rewound.put(key, -1L);
                        }
                    } else if (current > limit) {
                        value.setOrderedValue(limit);
                        rewound.put(key, limit);
                    }
                } finally {
                    Closeable.closeQuietly(value);
                }
            }
            return null;
        });
    }

    private static boolean startsWithAny(String key, Set<String> prefixes) {
        for (String p : prefixes)
            if (key.startsWith(p))
                return true;
        return false;
    }

    private void advance(File intentFile, Phase phase) {
        intent.phase = phase;
        intent.store(intentFile);
        maybeCrash(phase);
    }

    private void maybeCrash(Phase phase) {
        if (crashAfter == phase)
            throw new SimulatedCrashException(phase);
    }

    private interface MetaStoreAction<R> {
        R apply(TableStore<SCQMeta> metaStore);
    }

    private static <R> R withMetaStore(File queueDir, MetaStoreAction<R> action) {
        final SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(queueDir);
        builder.initializeMetadata();
        final TableStore<SCQMeta> metaStore = builder.metaStore();
        try {
            return action.apply(metaStore);
        } finally {
            Closeable.closeQuietly(metaStore);
        }
    }

    private static void moveIdempotent(File src, File dst) {
        if (src.isFile()) {
            if (dst.exists())
                throw new IllegalStateException("Refusing to overwrite " + dst + " while moving " + src);
            try {
                Files.createDirectories(dst.getParentFile().toPath());
                try {
                    Files.move(src.toPath(), dst.toPath(), StandardCopyOption.ATOMIC_MOVE);
                } catch (AtomicMoveNotSupportedException e) {
                    Files.move(src.toPath(), dst.toPath());
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        } else if (!dst.isFile()) {
            throw new IllegalStateException("Neither " + src + " nor " + dst + " exists");
        }
    }

    private static void moveIdempotentReplace(File src, File dst) {
        if (src.isFile()) {
            try {
                Files.createDirectories(dst.getParentFile().toPath());
                try {
                    Files.move(src.toPath(), dst.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                } catch (AtomicMoveNotSupportedException e) {
                    Files.move(src.toPath(), dst.toPath(), StandardCopyOption.REPLACE_EXISTING);
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        } else if (!dst.isFile()) {
            throw new IllegalStateException("Neither " + src + " nor " + dst + " exists");
        }
    }

    static void fsyncDirectory(File dir) {
        try (FileChannel ch = FileChannel.open(dir.toPath(), StandardOpenOption.READ)) {
            ch.force(true);
        } catch (IOException | UnsupportedOperationException ignored) {
            // Directory fsync is unsupported on some platforms; file renames remain atomic.
        }
    }

    private static void deleteRecursively(File f) {
        if (!f.exists())
            return;
        final File[] children = f.listFiles();
        if (children != null)
            for (File c : children)
                deleteRecursively(c);
        if (!f.delete() && f.exists())
            throw new IllegalStateException("Unable to delete " + f);
    }

    /** Durable repair plan: every decision is taken once, while the directory is still consistent. */
    private static final class Intent {
        File queueDir;
        long inclusiveForkIndex;
        long termEpoch;
        String quarantineSubdir;
        RollCycle rollCycle;
        int forkCycle;
        String forkCycleFile;
        String stagedFile;
        List<String> quarantineFiles = new ArrayList<>();
        int retainedMinCycle;
        int retainedMaxCycle;
        Set<String> indexKeys = new LinkedHashSet<>();
        Set<String> cycleKeys = new LinkedHashSet<>();
        Set<String> clearKeys = new LinkedHashSet<>();
        Set<String> nextIndexPrefixes = new LinkedHashSet<>();
        Phase phase = Phase.INTENT_RECORDED;

        private static String chooseUniqueQuarantineSubdir(File queueDir, long termEpoch,
                                                             List<String> quarantineFiles, String forkCycleFile) {
            final File base = new File(queueDir.getAbsoluteFile().getParentFile(),
                    queueDir.getAbsoluteFile().getName() + QUARANTINE_SUFFIX);
            for (int attempt = 0; ; attempt++) {
                final String candidate = attempt == 0 ? ("term-" + termEpoch) : ("term-" + termEpoch + "-" + attempt);
                final File dir = new File(base, candidate);
                boolean conflict = new File(dir, STAGING_DIR).exists();
                if (!conflict && forkCycleFile != null && new File(dir, forkCycleFile + PRE_REPAIR_SUFFIX).exists())
                    conflict = true;
                if (!conflict) {
                    for (String qf : quarantineFiles) {
                        if (new File(dir, qf).exists()) {
                            conflict = true;
                            break;
                        }
                    }
                }
                if (!conflict)
                    return candidate;
            }
        }

        static Intent plan(File queueDir, long forkIndex, long termEpoch, Set<String> indexKeys, Set<String> cycleKeys,
                           Set<String> clearKeys, Set<String> nextIndexPrefixes) {
            if (!queueDir.isDirectory())
                throw new IllegalStateException("Queue directory does not exist: " + queueDir);
            final Intent intent = new Intent();
            intent.queueDir = queueDir;
            intent.inclusiveForkIndex = forkIndex;
            intent.termEpoch = termEpoch;
            intent.indexKeys.addAll(indexKeys);
            intent.cycleKeys.addAll(cycleKeys);
            intent.clearKeys.addAll(clearKeys);
            intent.nextIndexPrefixes.addAll(nextIndexPrefixes);
            try (SingleChronicleQueue queue = SingleChronicleQueueBuilder.binary(queueDir).build()) {
                // Quiescence: a live process holding the write lock is mid-append; refuse before mutating anything.
                final WriteLock writeLock = queue.writeLock();
                writeLock.forceUnlockIfProcessIsDead();
                if (writeLock.locked())
                    throw new IllegalStateException("Queue " + queueDir + " is not quiesced: write lock is held by a live process");
                intent.rollCycle = queue.rollCycle();
                intent.forkCycle = forkIndex < 0 ? UNSET_CYCLE : intent.rollCycle.toCycle(forkIndex);
                if (forkIndex >= 0) {
                    try (ExcerptTailer tailer = queue.createTailer()) {
                        if (!tailer.moveToIndex(forkIndex))
                            throw new IllegalStateException("inclusiveForkIndex 0x" + Long.toHexString(forkIndex)
                                    + " is not a committed record of " + queueDir + " (full reseed required)");
                    }
                }
                final File[] files = queueDir.listFiles((d, n) -> n.endsWith(SingleChronicleQueue.SUFFIX));
                int min = UNSET_CYCLE;
                int max = UNSET_CYCLE;
                final TreeMap<Integer, String> quarantine = new TreeMap<>();
                if (files != null) {
                    for (File f : files) {
                        final int cycle = queue.cycleForRepairFile(f);
                        if (intent.forkCycle != UNSET_CYCLE && cycle <= intent.forkCycle) {
                            min = min == UNSET_CYCLE ? cycle : Math.min(min, cycle);
                            max = Math.max(max, cycle);
                            if (cycle == intent.forkCycle)
                                intent.forkCycleFile = f.getName();
                        } else {
                            quarantine.put(cycle, f.getName());
                        }
                    }
                }
                if (intent.forkCycle != UNSET_CYCLE && intent.forkCycleFile == null)
                    throw new IllegalStateException("Fork cycle file for cycle " + intent.forkCycle + " not found in " + queueDir);
                intent.quarantineFiles.addAll(quarantine.values());
                intent.retainedMinCycle = min;
                intent.retainedMaxCycle = max;
                intent.quarantineSubdir = chooseUniqueQuarantineSubdir(queueDir, termEpoch,
                        intent.quarantineFiles, intent.forkCycleFile);
            }
            return intent;
        }

        void store(File file) {
            final Properties p = new Properties();
            p.setProperty("queueDir", queueDir.getPath());
            p.setProperty("inclusiveForkIndex", Long.toString(inclusiveForkIndex));
            p.setProperty("termEpoch", Long.toString(termEpoch));
            if (quarantineSubdir != null)
                p.setProperty("quarantineSubdir", quarantineSubdir);
            p.setProperty("rollCycle", rollCycle.toString());
            p.setProperty("rollCycleClass", rollCycle.getClass().getName());
            p.setProperty("forkCycle", Integer.toString(forkCycle));
            if (forkCycleFile != null)
                p.setProperty("forkCycleFile", forkCycleFile);
            if (stagedFile != null)
                p.setProperty("stagedFile", stagedFile);
            p.setProperty("quarantineFiles", String.join(",", quarantineFiles));
            p.setProperty("retainedMinCycle", Integer.toString(retainedMinCycle));
            p.setProperty("retainedMaxCycle", Integer.toString(retainedMaxCycle));
            p.setProperty("indexKeys", String.join(",", indexKeys));
            p.setProperty("cycleKeys", String.join(",", cycleKeys));
            p.setProperty("clearKeys", String.join(",", clearKeys));
            p.setProperty("nextIndexPrefixes", String.join(",", nextIndexPrefixes));
            p.setProperty("phase", phase.name());
            final Path tmp = new File(file.getParentFile(), file.getName() + ".tmp").toPath();
            try {
                try (OutputStream out = Files.newOutputStream(tmp)) {
                    p.store(out, "QUEUE-205 offline fork repair intent (do not open the queue until resumed)");
                }
                try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                    ch.force(true);
                }
                try {
                    Files.move(tmp, file.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                } catch (AtomicMoveNotSupportedException e) {
                    Files.move(tmp, file.toPath(), StandardCopyOption.REPLACE_EXISTING);
                }
                fsyncDirectory(file.getParentFile());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        static Intent load(File file) {
            final Properties p = new Properties();
            try (InputStream in = Files.newInputStream(file.toPath())) {
                p.load(in);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            final Intent i = new Intent();
            i.queueDir = new File(p.getProperty("queueDir"));
            i.inclusiveForkIndex = Long.parseLong(p.getProperty("inclusiveForkIndex"));
            i.termEpoch = Long.parseLong(p.getProperty("termEpoch"));
            i.quarantineSubdir = p.getProperty("quarantineSubdir", "term-" + i.termEpoch);
            i.rollCycle = resolveRollCycle(p.getProperty("rollCycleClass"), p.getProperty("rollCycle"));
            i.forkCycle = Integer.parseInt(p.getProperty("forkCycle"));
            i.forkCycleFile = p.getProperty("forkCycleFile");
            i.stagedFile = p.getProperty("stagedFile");
            i.quarantineFiles = split(p.getProperty("quarantineFiles"));
            i.retainedMinCycle = Integer.parseInt(p.getProperty("retainedMinCycle"));
            i.retainedMaxCycle = Integer.parseInt(p.getProperty("retainedMaxCycle"));
            i.indexKeys = new LinkedHashSet<>(split(p.getProperty("indexKeys")));
            i.cycleKeys = new LinkedHashSet<>(split(p.getProperty("cycleKeys")));
            i.clearKeys = new LinkedHashSet<>(split(p.getProperty("clearKeys")));
            i.nextIndexPrefixes = new LinkedHashSet<>(split(p.getProperty("nextIndexPrefixes")));
            i.phase = Phase.valueOf(p.getProperty("phase"));
            return i;
        }

        private static List<String> split(String s) {
            final List<String> out = new ArrayList<>();
            if (s != null && !s.isEmpty())
                for (String part : s.split(","))
                    if (!part.isEmpty())
                        out.add(part);
            return out;
        }

        @SuppressWarnings({"unchecked", "rawtypes"})
        private static RollCycle resolveRollCycle(String className, String name) {
            try {
                final Class<?> c = Class.forName(className);
                if (c.isEnum())
                    return (RollCycle) Enum.valueOf((Class) c, name);
            } catch (ClassNotFoundException | IllegalArgumentException e) {
                // fall through
            }
            for (RollCycle rc : net.openhft.chronicle.queue.RollCycles.all())
                if (rc.toString().equals(name))
                    return rc;
            throw new IllegalStateException("Cannot resolve roll cycle " + className + "#" + name);
        }
    }
}
