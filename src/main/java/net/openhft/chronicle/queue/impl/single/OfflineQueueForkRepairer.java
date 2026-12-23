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
import net.openhft.chronicle.queue.impl.table.Metadata;
import net.openhft.chronicle.queue.impl.table.SingleTableBuilder;
import net.openhft.chronicle.threads.Pauser;
import net.openhft.chronicle.wire.DocumentContext;
import org.jetbrains.annotations.NotNull;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteOrder;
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
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;

/**
 * Restartable, offline cross-roll fork repair for a quiesced queue directory.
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
    static final int UNSET_CYCLE = -1;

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
    /** Canonical 64-bit FNV-1a offset basis used for prefix certification. */
    public static final long FNV64_OFFSET = 0xcbf29ce484222325L;
    /** Canonical 64-bit FNV-1a prime used for prefix certification. */
    public static final long FNV64_PRIME = 0x100000001b3L;

    private static final boolean NATIVE_BIG_ENDIAN = ByteOrder.nativeOrder() == ByteOrder.BIG_ENDIAN;
    private static final String STAGING_DIR = "staging";
    private static final String REPAIR_LOCK_FILE = "fork-repair.lock";
    private static final String INTENT_FORMAT_VERSION = "2";
    static volatile java.util.function.Consumer<Phase> afterPhasePersistedHook;

    static {
        // Ensure SCQMeta / SCQTRoll / SCQIndexing aliases are registered when OfflineQueueForkRepairer
        // is invoked as the first entry point in a cold CLI JVM before SingleChronicleQueueBuilder loads.
        SingleChronicleQueueBuilder.addAliases();
    }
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
        PREFIX_CERTIFIED,
        TABLE_KEYS_REWOUND,
        COMPLETE
    }

    /** Thrown when the queue prefix up to {@code inclusiveForkIndex} fails expected digest certification. */
    public static final class PrefixMismatchException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        public PrefixMismatchException(String message) {
            super(message);
        }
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

        /** @return the fork cycle, or {@link OfflineQueueForkRepairer#UNSET_CYCLE} when no common record exists */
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
        private Long expectedPrefixDigest;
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
            validateKeyNames("rewindIndexKeys", keys);
            indexKeys.addAll(Arrays.asList(keys));
            return this;
        }

        /** Metadata keys reset to {@code -1} on completion (for example a persisted divergence halt marker). */
        public Builder clearKeys(String... keys) {
            validateKeyNames("clearKeys", keys);
            clearKeys.addAll(Arrays.asList(keys));
            return this;
        }

        private static void validateKeyNames(String field, String... keys) {
            if (keys == null)
                throw new IllegalArgumentException(field + " must not be null");
            for (String k : keys) {
                if (k == null || k.isEmpty())
                    throw new IllegalArgumentException(field + " entry must be non-null and non-empty");
            }
        }

        /**
         * Requires the retained prefix {@code [first .. inclusiveForkIndex]} to match {@code expectedPrefixDigest}
         * both before recording the intent and after swapping the fork cycle, prior to clearing any halt markers.
         */
        public Builder expectedPrefixDigest(long expectedPrefixDigest) {
            this.expectedPrefixDigest = expectedPrefixDigest;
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
                    final boolean needsRewrite = pending.legacyV1Uncertified
                            || (pending.expectedPrefixDigest == null && expectedPrefixDigest != null);
                    pending.validateCompatible(queueDir, inclusiveForkIndex, termEpoch, indexKeys, cycleKeys,
                            clearKeys, nextIndexPrefixes, expectedPrefixDigest);
                    if (needsRewrite) {
                        pending.legacyV1Uncertified = false;
                        pending.store(intent);
                        fsyncDirectory(queueDir);
                    }
                    return new OfflineQueueForkRepairer(pending, crashAfter, true).run();
                }
                final Intent fresh = Intent.plan(queueDir, inclusiveForkIndex, termEpoch, indexKeys, cycleKeys,
                        clearKeys, nextIndexPrefixes, expectedPrefixDigest);
                fresh.store(intent);
                fsyncDirectory(queueDir);
                final OfflineQueueForkRepairer repairer = new OfflineQueueForkRepairer(fresh, crashAfter, false);
                notifyPhasePersisted(Phase.INTENT_RECORDED);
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
            if (intent.legacyV1Uncertified) {
                if (!intent.clearKeys.isEmpty()) {
                    throw new IllegalStateException("Legacy v1 fork-repair.intent in " + intentFile
                            + " requests clearing keys " + intent.clearKeys + " without a recorded prefix certificate; "
                            + "refusing uncertified resume. Recovery: either re-run "
                            + "OfflineQueueForkRepairer.forQueue(queueDir).inclusiveForkIndex(0x"
                            + Long.toHexString(intent.inclusiveForkIndex) + ").termEpoch(" + intent.termEpoch
                            + ").expectedPrefixDigest(<certifiedDigest>).clearKeys(...).repair() "
                            + "(or CertifiedCommonPrefix.repairForFailback(...)), or inspect the quarantine directory "
                            + quarantineDir(absDir, intent.termEpoch) + " offline and manually remove " + INTENT_FILE
                            + " only after verifying the queue state.");
                }
                // Unambiguous v1 repair without halt/key clearing: migrate losslessly to v2 before continuing.
                intent.legacyV1Uncertified = false;
                intent.store(intentFile);
                fsyncDirectory(absDir);
            }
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
            TableStore<?> heldMeta = null;
            NonStealingWriteLock heldWriteLock = null;
            NonStealingWriteLock heldAppendLock = null;
            boolean writeLocked = false;
            boolean appendLocked = false;
            try {
                final File metaFile = new File(queueDir, "metadata.cq4t");
                if (!metaFile.isFile())
                    throw new IllegalStateException("Queue metadata.cq4t is absent in " + queueDir
                            + "; refusing offline fork repair without metadata store and queue locks");
                heldMeta = SingleTableBuilder.binary(metaFile, Metadata.NoMeta.INSTANCE).build();
                heldWriteLock = new NonStealingWriteLock(heldMeta, "chronicle.write.lock");
                writeLocked = heldWriteLock.tryAcquireAfterDeadCleanup(queueDir, "write lock");
                heldAppendLock = new NonStealingWriteLock(heldMeta, TableStoreWriteLock.APPEND_LOCK_KEY);
                appendLocked = heldAppendLock.tryAcquireAfterDeadCleanup(queueDir, "append lock");
                return action.run();
            } finally {
                if (appendLocked && heldAppendLock != null)
                    heldAppendLock.unlock();
                if (writeLocked && heldWriteLock != null)
                    heldWriteLock.unlock();
                Closeable.closeQuietly(heldAppendLock, heldWriteLock, heldMeta);
                ALLOW_PENDING_REPAIR_OPEN.set(prev);
                // Release mappings even on failure so that callers can relocate the queue.
                BackgroundResourceReleaser.releasePendingResources();
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private RepairResult run() {
        // Windows cannot quarantine a file while the planning queue still maps it.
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
            withMetaStore(queueDir, intent.rollCycle, metaStore -> {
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

        if (intent.phase.compareTo(Phase.PREFIX_CERTIFIED) < 0) {
            if (intent.expectedPrefixDigest != null)
                verifyExpectedPrefix(queueDir, intent.rollCycle, intent.inclusiveForkIndex, intent.expectedPrefixDigest);
            advance(intentFile, Phase.PREFIX_CERTIFIED);
        } else if (intent.expectedPrefixDigest != null) {
            verifyExpectedPrefix(queueDir, intent.rollCycle, intent.inclusiveForkIndex, intent.expectedPrefixDigest);
        }

        final Map<String, Long> rewound = new TreeMap<>();
        if (intent.phase.compareTo(Phase.TABLE_KEYS_REWOUND) < 0) {
            withMetaStore(queueDir, intent.rollCycle, metaStore -> {
                rewindKeys(metaStore, rewound);
                return null;
            });
            advance(intentFile, Phase.TABLE_KEYS_REWOUND);
        }

        // COMPLETE: discard staging, keep quarantine for audit, then remove the marker last.
        // Finish unmapping the staging files before deleting the directory.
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
        try (SingleChronicleQueue source = openReadOnlyWithCycle(queueDir, rollCycle)) {
            final int indexCount;
            final int indexSpacing;
            final long sourceRollLength;
            try (SingleChronicleQueueStore store = source.storeForCycle(forkCycle, source.epoch(), false, null)) {
                if (store == null)
                    throw new IllegalStateException("Fork cycle " + forkCycle + " is missing from " + queueDir);
                indexCount = store.indexing.indexCount();
                indexSpacing = store.indexing.indexSpacing();
                sourceRollLength = store.file() != null ? store.file().length() : 0L;
            }
            final SingleChronicleQueueBuilder targetBuilder = SingleChronicleQueueBuilder.binary(staging)
                    .rollCycle(source.rollCycle())
                    .epoch(source.epoch())
                    .wireType(source.wireType())
                    .indexCount(indexCount)
                    .indexSpacing(indexSpacing);
            if (sourceRollLength >= net.openhft.chronicle.core.OS.SAFE_PAGE_SIZE && sourceRollLength < targetBuilder.blockSize())
                targetBuilder.blockSize(sourceRollLength);
            try (SingleChronicleQueue target = targetBuilder.build();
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
        // The verification pass mapped both files that are about to be renamed.
        BackgroundResourceReleaser.releasePendingResources();
        Jvm.startup().on(OfflineQueueForkRepairer.class, "Staged fork cycle " + forkCycle + " with " + copied
                + " records up to 0x" + Long.toHexString(forkIndex) + " as " + stagedName);
        return stagedName;
    }

    private String verifyStaged(File queueDir, File staging, long firstIndex, long forkIndex) {
        String stagedName = null;
        try (SingleChronicleQueue source = openReadOnlyWithCycle(queueDir, intent.rollCycle);
             SingleChronicleQueue staged = openReadOnlyWithCycle(staging, intent.rollCycle);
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

    private static void notifyPhasePersisted(Phase phase) {
        final java.util.function.Consumer<Phase> hook = afterPhasePersistedHook;
        if (hook != null)
            hook.accept(phase);
    }

    private void advance(File intentFile, Phase phase) {
        intent.phase = phase;
        intent.store(intentFile);
        notifyPhasePersisted(phase);
        maybeCrash(phase);
    }

    private void maybeCrash(Phase phase) {
        if (crashAfter == phase)
            throw new SimulatedCrashException(phase);
    }

    private interface MetaStoreAction<R> {
        R apply(TableStore<SCQMeta> metaStore);
    }

    private static <R> R withMetaStore(File queueDir, RollCycle rollCycle, MetaStoreAction<R> action) {
        final SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(queueDir);
        if (rollCycle != null)
            builder.rollCycle(rollCycle);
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
            Jvm.debug().on(OfflineQueueForkRepairer.class, "Directory fsync skipped for " + dir, ignored);
        }
    }

    private static final class NonStealingWriteLock extends TableStoreWriteLock {
        NonStealingWriteLock(TableStore<?> tableStore, String lockKey) {
            super(tableStore, Pauser::balanced, 0L, lockKey);
        }

        boolean tryAcquireAfterDeadCleanup(File queueDir, String label) {
            forceUnlockIfProcessIsDead();
            if (!this.lock.compareAndSwapValue(UNLOCKED, PID))
                throw new IllegalStateException("Queue " + queueDir + " is not quiesced: " + label + " is held by a live process");
            return true;
        }
    }

    private static SingleChronicleQueue openReadOnlyWithCycle(File dir, RollCycle rollCycle) {
        final SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(dir).readOnly(true);
        final RollCycle resolved = rollCycle != null ? rollCycle : readPersistedRollCycle(dir);
        if (resolved != null)
            builder.rollCycle(resolved);
        return builder.build();
    }

    private static RollCycle readPersistedRollCycle(File queueDir) {
        final File metaFile = new File(queueDir, "metadata.cq4t");
        if (!metaFile.isFile())
            return null;
        final TableStore<?> store = SingleTableBuilder.binary(metaFile, Metadata.NoMeta.INSTANCE).readOnly(true).build();
        try {
            if (store.metadata() instanceof SCQMeta) {
                final String fmt = ((SCQMeta) store.metadata()).roll().format();
                for (RollCycle rc : net.openhft.chronicle.queue.RollCycles.all())
                    if (rc.format().equals(fmt))
                        return rc;
            }
            return null;
        } finally {
            Closeable.closeQuietly(store);
        }
    }

    /** Computes the canonical 64-bit FNV-1a digest over {@code [first .. inclusiveForkIndex]}. */
    public static long cumulativePrefixHash64(@NotNull SingleChronicleQueue queue, long inclusiveForkIndex) {
        if (inclusiveForkIndex < 0)
            return FNV64_OFFSET;
        long hash = FNV64_OFFSET;
        boolean reached = false;
        try (ExcerptTailer tailer = queue.createTailer()) {
            tailer.toStart();
            for (; ; ) {
                try (DocumentContext dc = tailer.readingDocument()) {
                    if (!dc.isPresent())
                        break;
                    final long index = dc.index();
                    if (index > inclusiveForkIndex)
                        break;
                    final Bytes<?> bytes = dc.wire().bytes();
                    final long len = bytes.readRemaining();
                    hash = fnvUpdateLongLe(hash, index);
                    hash = fnvUpdateIntLe(hash, (int) len);
                    hash = fnvUpdateBytes(hash, bytes, bytes.readPosition(), len);
                    if (index == inclusiveForkIndex) {
                        reached = true;
                        break;
                    }
                }
            }
        }
        if (!reached)
            throw new PrefixMismatchException("Prefix bound 0x" + Long.toHexString(inclusiveForkIndex)
                    + " is not a committed/retained record of " + queue.fileAbsolutePath() + " (full reseed required)");
        return hash;
    }

    private static void verifyExpectedPrefix(File queueDir, RollCycle rollCycle, long inclusiveForkIndex, long expectedDigest) {
        try (SingleChronicleQueue queue = openReadOnlyWithCycle(queueDir, rollCycle)) {
            verifyExpectedPrefixOnQueue(queueDir, queue, inclusiveForkIndex, expectedDigest);
        }
        BackgroundResourceReleaser.releasePendingResources();
    }

    private static void verifyExpectedPrefixOnQueue(File queueDir, SingleChronicleQueue queue,
                                                    long inclusiveForkIndex, long expectedDigest) {
        if (inclusiveForkIndex >= 0 && queue.lastIndex() < inclusiveForkIndex)
            throw new PrefixMismatchException("Local queue " + queueDir + " ends at 0x"
                    + Long.toHexString(queue.lastIndex()) + " before certified fork index 0x"
                    + Long.toHexString(inclusiveForkIndex) + "; preserve both directories and reseed");
        final long local = cumulativePrefixHash64(queue, inclusiveForkIndex);
        if (local != expectedDigest)
            throw new PrefixMismatchException("Common-prefix digest mismatch at fork index 0x"
                    + Long.toHexString(inclusiveForkIndex) + " for " + queueDir + ": local=0x" + Long.toHexString(local)
                    + " certified=0x" + Long.toHexString(expectedDigest)
                    + " (history diverged earlier; preserve both directories and reseed from the trusted primary)");
    }

    private static long fnvUpdateLongLe(long hash, long value) {
        long h = hash;
        for (int b = 0; b < 8; b++)
            h = (h ^ ((value >>> (b * 8)) & 0xFF)) * FNV64_PRIME;
        return h;
    }

    private static long fnvUpdateIntLe(long hash, int value) {
        long h = hash;
        for (int b = 0; b < 4; b++)
            h = (h ^ ((value >>> (b * 8)) & 0xFF)) * FNV64_PRIME;
        return h;
    }

    private static long fnvUpdateBytes(long hash, Bytes<?> bytes, long start, long len) {
        long h = hash;
        long pos = start;
        final long bulkEnd = start + (len & ~7L);
        while (pos < bulkEnd) {
            long word = bytes.readLong(pos);
            if (NATIVE_BIG_ENDIAN)
                word = Long.reverseBytes(word);
            for (int b = 0; b < 8; b++)
                h = (h ^ ((word >>> (b * 8)) & 0xFF)) * FNV64_PRIME;
            pos += 8;
        }
        final long end = start + len;
        while (pos < end) {
            h = (h ^ bytes.readUnsignedByte(pos)) * FNV64_PRIME;
            pos++;
        }
        return h;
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
        Long expectedPrefixDigest;
        boolean legacyV1Uncertified;
        Phase phase = Phase.INTENT_RECORDED;

        void validateCompatible(File dir, long forkIndex, long term, Set<String> reqIndexKeys,
                                Set<String> reqCycleKeys, Set<String> reqClearKeys,
                                Set<String> reqNextIndexPrefixes, Long reqExpectedDigest) {
            if (this.inclusiveForkIndex != forkIndex || this.termEpoch != term)
                throw new IllegalStateException("A different fork repair is pending for " + dir
                        + " (forkIndex=0x" + Long.toHexString(this.inclusiveForkIndex) + ", term="
                        + this.termEpoch + "); resume it first");
            if (!this.indexKeys.equals(reqIndexKeys)
                    || !this.cycleKeys.equals(reqCycleKeys)
                    || !this.clearKeys.equals(reqClearKeys)
                    || !this.nextIndexPrefixes.equals(reqNextIndexPrefixes))
                throw new IllegalStateException("Pending fork repair key sets for " + dir
                        + " are immutable and do not match caller request");
            if (this.expectedPrefixDigest != null && reqExpectedDigest == null)
                throw new IllegalStateException("Pending fork repair prefix certificate requirement for " + dir
                        + " does not match caller request (cannot downgrade certified intent to uncertified)");
            if (this.expectedPrefixDigest != null && !Objects.equals(this.expectedPrefixDigest, reqExpectedDigest))
                throw new PrefixMismatchException("Pending fork repair expected digest 0x"
                        + Long.toHexString(this.expectedPrefixDigest) + " does not match supplied certificate 0x"
                        + Long.toHexString(reqExpectedDigest) + " for " + dir);
            if (this.expectedPrefixDigest == null && reqExpectedDigest != null) {
                // Upgrade an uncertified v1 or first-pass v2 intent only after proving the supplied certificate matches.
                verifyExpectedPrefix(dir, this.rollCycle, this.inclusiveForkIndex, reqExpectedDigest);
                this.expectedPrefixDigest = reqExpectedDigest;
            }
        }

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
                           Set<String> clearKeys, Set<String> nextIndexPrefixes, Long expectedPrefixDigest) {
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
            intent.expectedPrefixDigest = expectedPrefixDigest;
            try (SingleChronicleQueue queue = openReadOnlyWithCycle(queueDir, null)) {
                intent.rollCycle = queue.rollCycle();
                intent.forkCycle = forkIndex < 0 ? UNSET_CYCLE : intent.rollCycle.toCycle(forkIndex);
                if (forkIndex >= 0) {
                    try (ExcerptTailer tailer = queue.createTailer()) {
                        if (!tailer.moveToIndex(forkIndex))
                            throw new IllegalStateException("inclusiveForkIndex 0x" + Long.toHexString(forkIndex)
                                    + " is not a committed record of " + queueDir + " (full reseed required)");
                    }
                }
                if (expectedPrefixDigest != null)
                    verifyExpectedPrefixOnQueue(queueDir, queue, forkIndex, expectedPrefixDigest);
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
            p.setProperty("intentFormatVersion", INTENT_FORMAT_VERSION);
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
            storeCollection(p, "quarantineFiles", quarantineFiles);
            p.setProperty("retainedMinCycle", Integer.toString(retainedMinCycle));
            p.setProperty("retainedMaxCycle", Integer.toString(retainedMaxCycle));
            storeCollection(p, "indexKeys", indexKeys);
            storeCollection(p, "cycleKeys", cycleKeys);
            storeCollection(p, "clearKeys", clearKeys);
            storeCollection(p, "nextIndexPrefixes", nextIndexPrefixes);
            p.setProperty("hasExpectedPrefixDigest", expectedPrefixDigest != null ? "true" : "false");
            if (expectedPrefixDigest != null)
                p.setProperty("expectedPrefixDigest", Long.toString(expectedPrefixDigest));
            p.setProperty("phase", phase.name());
            final Path tmp = new File(file.getParentFile(), file.getName() + ".tmp").toPath();
            try {
                try (OutputStream out = Files.newOutputStream(tmp)) {
                    p.store(out, "QUEUE-205 offline fork repair intent v2 (do not open the queue until resumed)");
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
            final String version = p.getProperty("intentFormatVersion");
            if (version == null)
                return loadLegacyV1(p, file);
            if (!INTENT_FORMAT_VERSION.equals(version)) {
                throw new IllegalStateException("Unsupported, legacy, or corrupt fork-repair.intent format version ("
                        + version + ") in " + file + "; explicit operator recovery policy required");
            }
            try {
                final Intent i = new Intent();
                i.queueDir = new File(requireProperty(p, "queueDir", file));
                i.inclusiveForkIndex = Long.parseLong(requireProperty(p, "inclusiveForkIndex", file));
                i.termEpoch = Long.parseLong(requireProperty(p, "termEpoch", file));
                i.quarantineSubdir = p.getProperty("quarantineSubdir", "term-" + i.termEpoch);
                i.rollCycle = resolveRollCycle(
                        requireProperty(p, "rollCycleClass", file),
                        requireProperty(p, "rollCycle", file));
                i.forkCycle = Integer.parseInt(requireProperty(p, "forkCycle", file));
                i.forkCycleFile = p.getProperty("forkCycleFile");
                i.stagedFile = p.getProperty("stagedFile");
                i.quarantineFiles = loadCollection(p, "quarantineFiles", file);
                i.retainedMinCycle = Integer.parseInt(requireProperty(p, "retainedMinCycle", file));
                i.retainedMaxCycle = Integer.parseInt(requireProperty(p, "retainedMaxCycle", file));
                i.indexKeys = new LinkedHashSet<>(loadCollection(p, "indexKeys", file));
                i.cycleKeys = new LinkedHashSet<>(loadCollection(p, "cycleKeys", file));
                i.clearKeys = new LinkedHashSet<>(loadCollection(p, "clearKeys", file));
                i.nextIndexPrefixes = new LinkedHashSet<>(loadCollection(p, "nextIndexPrefixes", file));

                final String hasProof = p.getProperty("hasExpectedPrefixDigest");
                if ("true".equals(hasProof)) {
                    i.expectedPrefixDigest = Long.parseLong(requireProperty(p, "expectedPrefixDigest", file));
                } else if ("false".equals(hasProof)) {
                    if (p.getProperty("expectedPrefixDigest") != null) {
                        throw new IllegalStateException("Corrupt fork-repair.intent has expectedPrefixDigest while hasExpectedPrefixDigest=false: " + file);
                    }
                    i.expectedPrefixDigest = null;
                } else {
                    throw new IllegalStateException("Missing or malformed hasExpectedPrefixDigest (" + hasProof + ") in " + file);
                }
                i.phase = Phase.valueOf(requireProperty(p, "phase", file));
                return i;
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException("Corrupt fork-repair.intent in " + file + ": " + e.getMessage(), e);
            }
        }

        private static Intent loadLegacyV1(Properties p, File file) {
            // Reject stripped/corrupted v2 intents so certificate flags or indexed collections can never be bypassed.
            for (String key : p.stringPropertyNames()) {
                if ("hasExpectedPrefixDigest".equals(key)
                        || "expectedPrefixDigest".equals(key)
                        || key.endsWith(".count")
                        || key.startsWith("quarantineFiles.")
                        || key.startsWith("indexKeys.")
                        || key.startsWith("cycleKeys.")
                        || key.startsWith("clearKeys.")
                        || key.startsWith("nextIndexPrefixes.")) {
                    throw new IllegalStateException("Corrupt or downgraded unversioned fork-repair.intent contains v2 key '"
                            + key + "' in " + file + "; refusing legacy v1 fallback (check expectedPrefixDigest)");
                }
            }
            try {
                final Intent i = new Intent();
                i.queueDir = new File(requireProperty(p, "queueDir", file));
                i.inclusiveForkIndex = Long.parseLong(requireProperty(p, "inclusiveForkIndex", file));
                i.termEpoch = Long.parseLong(requireProperty(p, "termEpoch", file));
                i.quarantineSubdir = p.getProperty("quarantineSubdir", "term-" + i.termEpoch);
                i.rollCycle = resolveRollCycle(
                        requireProperty(p, "rollCycleClass", file),
                        requireProperty(p, "rollCycle", file));
                i.forkCycle = Integer.parseInt(requireProperty(p, "forkCycle", file));
                i.forkCycleFile = p.getProperty("forkCycleFile");
                i.stagedFile = p.getProperty("stagedFile");
                i.quarantineFiles = splitLegacyCsv(p.getProperty("quarantineFiles"));
                for (String qf : i.quarantineFiles) {
                    if (qf.contains("/") || qf.contains("\\") || qf.contains("..")) {
                        throw new IllegalStateException("Unsafe path segment in legacy v1 quarantineFiles '"
                                + qf + "' in " + file);
                    }
                }
                i.retainedMinCycle = Integer.parseInt(requireProperty(p, "retainedMinCycle", file));
                i.retainedMaxCycle = Integer.parseInt(requireProperty(p, "retainedMaxCycle", file));
                i.indexKeys = new LinkedHashSet<>(splitLegacyCsv(p.getProperty("indexKeys")));
                i.cycleKeys = new LinkedHashSet<>(splitLegacyCsv(p.getProperty("cycleKeys")));
                i.clearKeys = new LinkedHashSet<>(splitLegacyCsv(p.getProperty("clearKeys")));
                i.nextIndexPrefixes = new LinkedHashSet<>(splitLegacyCsv(p.getProperty("nextIndexPrefixes")));
                i.phase = Phase.valueOf(requireProperty(p, "phase", file));
                i.expectedPrefixDigest = null;
                i.legacyV1Uncertified = true;
                return i;
            } catch (IllegalArgumentException e) {
                throw new IllegalStateException("Corrupt legacy v1 fork-repair.intent in " + file + ": "
                        + e.getMessage(), e);
            }
        }

        private static List<String> splitLegacyCsv(String raw) {
            final List<String> out = new ArrayList<>();
            if (raw != null && !raw.isEmpty()) {
                for (String part : raw.split(",")) {
                    if (!part.isEmpty())
                        out.add(part);
                }
            }
            return out;
        }

        private static String requireProperty(Properties p, String key, File file) {
            final String val = p.getProperty(key);
            if (val == null)
                throw new IllegalStateException("Missing required property '" + key + "' in " + file);
            return val;
        }

        private static void storeCollection(Properties p, String prefix, java.util.Collection<String> items) {
            p.setProperty(prefix + ".count", Integer.toString(items.size()));
            int idx = 0;
            for (String item : items) {
                p.setProperty(prefix + "." + idx, item);
                idx++;
            }
        }

        private static List<String> loadCollection(Properties p, String prefix, File file) {
            final int count = Integer.parseInt(requireProperty(p, prefix + ".count", file));
            if (count < 0)
                throw new IllegalStateException("Negative " + prefix + ".count in " + file);
            final List<String> out = new ArrayList<>(count);
            for (int idx = 0; idx < count; idx++)
                out.add(requireProperty(p, prefix + "." + idx, file));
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
