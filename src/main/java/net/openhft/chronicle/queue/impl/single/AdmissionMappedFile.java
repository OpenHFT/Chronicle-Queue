/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.BytesStore;
import net.openhft.chronicle.bytes.MappedBytes;
import net.openhft.chronicle.bytes.MappedBytesStore;
import net.openhft.chronicle.bytes.MappedBytesStoreFactory;
import net.openhft.chronicle.bytes.MappedFile;
import net.openhft.chronicle.bytes.NewChunkListener;
import net.openhft.chronicle.bytes.SyncMode;
import net.openhft.chronicle.bytes.internal.ChunkedMappedBytes;
import net.openhft.chronicle.core.io.ClosedIllegalStateException;
import net.openhft.chronicle.core.io.ReferenceOwner;
import net.openhft.chronicle.core.io.ThreadingIllegalStateException;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileLock;

/**
 * Delegating {@link MappedFile} used only when an opt-in {@code minFreeDiskSpaceBytes} admission
 * threshold is configured on a writable {@link SingleChronicleQueue}. Checks disk-space admission
 * immediately before growing the backing file for a new chunk.
 */
final class AdmissionMappedFile extends MappedFile {

    private final MappedFile delegate;
    private final SingleChronicleQueue queue;

    AdmissionMappedFile(@NotNull MappedFile delegate, @NotNull SingleChronicleQueue queue) {
        super(delegate.file(), delegate.readOnly());
        this.delegate = delegate;
        this.queue = queue;
        delegate.reserveTransfer(INIT, this);
    }

    @Override
    public MappedBytesStore acquireByteStore(ReferenceOwner id, long position, BytesStore<?, ?> oldByteStore,
                                             MappedBytesStoreFactory mappedBytesStoreFactory)
            throws IOException, IllegalArgumentException, ClosedIllegalStateException, ThreadingIllegalStateException {
        if (!readOnly()) {
            final long chunk = position / chunkSize();
            final long requiredSize = (chunk + 1L) * chunkSize() + overlapSize();
            if (requiredSize > delegate.actualSize()) {
                queue.checkDiskSpaceAdmission(file(), "chunk growth");
            }
        }
        return delegate.acquireByteStore(id, position, oldByteStore, mappedBytesStoreFactory);
    }

    @Override
    protected void performRelease() {
        delegate.release(this);
    }

    @Override
    protected boolean canReleaseInBackground() {
        return false;
    }

    @Override
    public String referenceCounts() {
        return delegate.referenceCounts();
    }

    @Override
    public long capacity() {
        return delegate.capacity();
    }

    @Override
    public long chunkSize() {
        return delegate.chunkSize();
    }

    @Override
    public long overlapSize() {
        return delegate.overlapSize();
    }

    @Override
    public void setNewChunkListener(NewChunkListener newChunkListener) {
        super.setNewChunkListener(newChunkListener);
        delegate.setNewChunkListener(newChunkListener);
    }

    @Override
    public long actualSize() {
        return delegate.actualSize();
    }

    @Override
    public RandomAccessFile raf() {
        return delegate.raf();
    }

    @Override
    public FileLock lock(long position, long size, boolean shared) throws IOException {
        return delegate.lock(position, size, shared);
    }

    @Override
    public FileLock tryLock(long position, long size, boolean shared) throws IOException {
        return delegate.tryLock(position, size, shared);
    }

    @Override
    public long chunkCount() {
        return delegate.chunkCount();
    }

    @Override
    public void chunkCount(long[] chunkCount) {
        delegate.chunkCount(chunkCount);
    }

    @Override
    public MappedBytes createBytesFor() throws ClosedIllegalStateException {
        return new ChunkedMappedBytes(this);
    }

    @Override
    public void syncMode(SyncMode syncMode) {
        delegate.syncMode(syncMode);
    }
}
