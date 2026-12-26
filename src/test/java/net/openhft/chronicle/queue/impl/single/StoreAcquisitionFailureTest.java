/*
 * Copyright 2013-2025 chronicle.software; SPDX-License-Identifier: Apache-2.0
 */
package net.openhft.chronicle.queue.impl.single;

import net.openhft.chronicle.bytes.MappedBytes;
import net.openhft.chronicle.core.Jvm;
import net.openhft.chronicle.core.io.BackgroundResourceReleaser;
import net.openhft.chronicle.core.io.Closeable;
import net.openhft.chronicle.core.io.IORuntimeException;
import net.openhft.chronicle.core.time.SetTimeProvider;
import net.openhft.chronicle.queue.QueueTestCommon;
import net.openhft.chronicle.queue.impl.WireStoreFactory;
import net.openhft.chronicle.wire.BinaryWire;
import net.openhft.chronicle.wire.ValueOut;
import net.openhft.chronicle.wire.Wire;
import net.openhft.chronicle.wire.WireKey;
import net.openhft.chronicle.wire.WireOut;
import net.openhft.chronicle.wire.WriteMarshallable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static net.openhft.chronicle.queue.impl.WireStoreSupplier.CreateStrategy.CREATE;
import static net.openhft.chronicle.queue.rollcycles.TestRollCycles.TEST_DAILY;
import static org.junit.Assert.*;

@RunWith(Parameterized.class)
public class StoreAcquisitionFailureTest extends QueueTestCommon {
    @Parameterized.Parameters(name = "error={0}")
    public static Collection<Object[]> parameters() {
        return Arrays.asList(new Object[]{false}, new Object[]{true});
    }

    @Parameterized.Parameter
    public boolean error;

    @Test
    public void factoryFailureReleasesProvisionalBytes() {
        assertReleasedAfterFailure("factory");
    }

    @Test
    public void preInitialisationFailureReleasesProvisionalBytes() {
        Throwable failure = error ? new AssertionError("injected pre-init") : new IORuntimeException("injected pre-init");
        java.util.concurrent.atomic.AtomicBoolean failPauser = new java.util.concurrent.atomic.AtomicBoolean();
        java.util.function.Supplier<net.openhft.chronicle.threads.TimingPauser> defaultPauser =
                SingleChronicleQueueBuilder.binary(getTmpDir()).pauserSupplier();
        SingleChronicleQueueBuilder builder = SingleChronicleQueueBuilder.binary(getTmpDir())
                .rollCycle(TEST_DAILY)
                .testBlockSize()
                .pauserSupplier(() -> {
                    if (failPauser.get())
                        throw Jvm.rethrow(failure);
                    return defaultPauser.get();
                });
        try (SingleChronicleQueue queue = builder.build()) {
            failPauser.set(true);
            assertSame(failure, assertThrows(Throwable.class, () -> queue.storeSupplier().acquire(queue.cycle(), CREATE)));
        } finally {
            failPauser.set(false);
        }
        BackgroundResourceReleaser.releasePendingResources();
        assertReferencesReleased();
    }

    @Test
    public void headerSerialisationFailureReleasesConstructedStore() {
        assertReleasedAfterFailure("header");
    }

    @Test
    public void indexInitialisationFailureReleasesConstructedStore() {
        assertReleasedAfterFailure("index");
    }

    @Test
    public void factoryFailuresReleaseBeforeQueueCloseAndAllowSuccessfulTransfer() {
        assertRepeatedFailureAndSuccessfulTransfer("factory");
    }

    @Test
    public void headerFailuresReleaseBeforeQueueCloseAndAllowSuccessfulTransfer() {
        assertRepeatedFailureAndSuccessfulTransfer("header");
    }

    @Test
    public void indexFailuresReleaseBeforeQueueCloseAndAllowSuccessfulTransfer() {
        assertRepeatedFailureAndSuccessfulTransfer("index");
    }

    @Test
    public void checkedFactoryFailuresReleaseProvisionalBytesBeforeQueueClose() {
        Throwable failure = error ? new Throwable("injected factory") : new Exception("injected factory");
        assertRepeatedFailureAndSuccessfulTransfer("factory", failure);
    }

    @Test
    public void checkedIndexFailuresReleaseConstructedStoreBeforeQueueClose() {
        Throwable failure = error ? new Throwable("injected index") : new Exception("injected index");
        assertRepeatedFailureAndSuccessfulTransfer("index", failure);
    }

    @Test
    public void ioAndTimeoutIndexFailuresReleaseConstructedStoreBeforeQueueClose() {
        Exception failure = error ? new TimeoutException("injected index") : new IOException("injected index");
        assertRepeatedFailureAndSuccessfulTransfer("index", failure);
    }

    @Test
    public void checkedHeaderFailuresReleaseBeforeQueueCloseAndAllowSuccessfulTransfer() {
        Throwable failure = error ? new Throwable("injected header") : new Exception("injected header");
        assertFalse(failure instanceof RuntimeException);
        assertFalse(failure instanceof Error);
        assertRepeatedFailureAndSuccessfulTransfer("checked-header", failure);
    }

    private void assertRepeatedFailureAndSuccessfulTransfer(String phase) {
        Throwable failure = error ? new AssertionError("injected " + phase) : new IORuntimeException("injected " + phase);
        assertRepeatedFailureAndSuccessfulTransfer(phase, failure);
    }

    private void assertRepeatedFailureAndSuccessfulTransfer(String phase, Throwable failure) {
        FailingBuilder builder = new FailingBuilder(phase, failure);
        SetTimeProvider time = new SetTimeProvider();
        builder.path(getTmpDir()).rollCycle(TEST_DAILY).testBlockSize().timeProvider(time);
        try (SingleChronicleQueue queue = builder.build()) {
            for (int attempt = 0; attempt < 2; attempt++) {
                try {
                    assertSame(failure, assertThrows(Throwable.class, () -> queue.storeSupplier().acquire(queue.cycle(), CREATE)));
                    BackgroundResourceReleaser.releasePendingResources();
                    assertFalse("Queue stays open across failures", queue.isClosed());
                    if (builder.store != null)
                        assertTrue("Failed store closes before Queue.close", builder.store.isClosed());
                    assertEquals("Failed bytes release before Queue.close", 0, builder.bytes.refCount());
                    assertEquals("Failed mapping releases before Queue.close", 0, builder.bytes.mappedFile().refCount());
                } finally {
                    // Reclaim deliberate baseline leaks after observing them, not before the assertions.
                    Closeable.closeQuietly(builder.store, builder.bytes);
                    BackgroundResourceReleaser.releasePendingResources();
                }
                // Use a fresh cycle to isolate acquisition ownership from incomplete-header recovery.
                time.advanceMillis(TimeUnit.DAYS.toMillis(1));
            }
            builder.failuresEnabled = false;
            try (SingleChronicleQueueStore store = queue.storeSupplier().acquire(queue.cycle(), CREATE)) {
                assertNotNull(store);
                assertSame(builder.store, store);
                assertFalse("Successful return transfers a live store to its caller", store.isClosed());
                assertTrue("Returned bytes remain reserved", builder.bytes.refCount() > 0);
                assertEquals("An empty returned store has no data writes", 0, store.writePosition());
            }
            BackgroundResourceReleaser.releasePendingResources();
            assertTrue(builder.store.isClosed());
            assertEquals(0, builder.bytes.refCount());
            assertEquals(0, builder.bytes.mappedFile().refCount());
        } finally {
            Closeable.closeQuietly(builder.store, builder.bytes);
            BackgroundResourceReleaser.releasePendingResources();
        }
    }

    private void assertReleasedAfterFailure(String phase) {
        Throwable failure = error ? new AssertionError("injected " + phase) : new IORuntimeException("injected " + phase);
        FailingBuilder builder = new FailingBuilder(phase, failure);
        builder.path(getTmpDir()).rollCycle(TEST_DAILY).testBlockSize();
        try {
            try (SingleChronicleQueue queue = builder.build()) {
                assertSame(failure, assertThrows(Throwable.class, () -> queue.storeSupplier().acquire(queue.cycle(), CREATE)));
            }
            BackgroundResourceReleaser.releasePendingResources();
            assertNotNull(builder.bytes);
            if (builder.store != null)
                assertTrue("Constructed store must be closed", builder.store.isClosed());
            assertEquals("Provisional bytes reservation", 0, builder.bytes.refCount());
            assertEquals("Mapped file reservations after Queue.close", 0, builder.bytes.mappedFile().refCount());
        } finally {
            // Keep a deliberately failing baseline run from leaking into the following parameter/test.
            Closeable.closeQuietly(builder.store, builder.bytes);
            BackgroundResourceReleaser.releasePendingResources();
        }
    }

    private static final class FailingBuilder extends SingleChronicleQueueBuilder {
        private final String phase;
        private final Throwable failure;
        private MappedBytes bytes;
        private SingleChronicleQueueStore store;
        private boolean failuresEnabled = true;

        private FailingBuilder(String phase, Throwable failure) {
            this.phase = phase;
            this.failure = failure;
        }

        @Override
        public WireStoreFactory storeFactory() {
            return (queue, wire) -> {
                bytes = (MappedBytes) wire.bytes();
                if (!failuresEnabled) {
                    store = super.storeFactory().apply(queue, wire);
                    assertFalse("Builder must transfer a live store after header serialization", store.isClosed());
                    return store;
                }
                if ("factory".equals(phase))
                    throw Jvm.rethrow(failure);
                if ("checked-header".equals(phase)) {
                    // A concrete ValueOut lets the original checked throwable escape without proxy wrapping.
                    return createStore(queue, new BinaryWire(bytes) {
                        @Override
                        public ValueOut writeEventName(WireKey key) {
                            return new BinaryValueOut() {
                                @Override
                                public WireOut typedMarshallable(WriteMarshallable marshallable) {
                                    store = (SingleChronicleQueueStore) marshallable;
                                    throw Jvm.rethrow(failure);
                                }
                            };
                        }
                    });
                }
                if ("header".equals(phase)) {
                    Wire failingWire = (Wire) Proxy.newProxyInstance(Wire.class.getClassLoader(), new Class<?>[]{Wire.class},
                            (proxy, method, args) -> {
                                if ("writeEventName".equals(method.getName()))
                                    return Proxy.newProxyInstance(ValueOut.class.getClassLoader(), new Class<?>[]{ValueOut.class},
                                            (valueProxy, valueMethod, valueArgs) -> {
                                                if ("typedMarshallable".equals(valueMethod.getName())) {
                                                    store = (SingleChronicleQueueStore) valueArgs[0];
                                                    throw failure;
                                                }
                                                throw new AssertionError("Unexpected call: " + valueMethod);
                                            });
                                try {
                                    return method.invoke(wire, args);
                                } catch (InvocationTargetException e) {
                                    throw e.getCause();
                                }
                            });
                    return createStore(queue, failingWire);
                }
                store = new SingleChronicleQueueStore(queue.rollCycle(), queue.wireType(), bytes,
                        queue.indexCount(), queue.indexSpacing()) {
                    @Override
                    public void initIndex(Wire wire) {
                        throw Jvm.rethrow(failure);
                    }
                };
                return store;
            };
        }
    }
}
