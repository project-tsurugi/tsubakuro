/*
 * Copyright 2023-2026 Project Tsurugi.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.tsurugidb.tsubakuro.common.impl;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import com.tsurugidb.core.proto.CoreResponse;
import com.tsurugidb.tsubakuro.common.ShutdownType;
import com.tsurugidb.tsubakuro.util.FutureResponse;

/**
 * Tests of {@link SessionImpl#shutdown(ShutdownType)} where the shutdown request is delayed or cannot be sent.
 */
class SessionImplShutdownTest {

    private static final Duration TEST_TIMEOUT = Duration.ofSeconds(20);

    private static class TrackingWire extends MockWire {
        final AtomicBoolean closed = new AtomicBoolean();

        @Override
        public void close() throws IOException, InterruptedException {
            closed.set(true);
            super.close();
        }
    }

    private static RequestHandler shutdownSucceeds() throws IOException {
        var out = new ByteArrayOutputStream();
        CoreResponse.Shutdown.newBuilder().build().writeDelimitedTo(out);
        return RequestHandler.returns(out.toByteArray());
    }

    private static RequestHandler sendFails() {
        return (serviceId, payload) -> {
            throw new IOException("link lost (for test)");
        };
    }

    /**
     * Makes the Disposer hold back the shutdown request until release is set,
     * as a Transaction whose dispose request has not been replied does.
     */
    private static AtomicBoolean holdDisposer(SessionImpl session) {
        var release = new AtomicBoolean();
        session.disposer().add(() -> release.get());
        return release;
    }

    private static void awaitClosed(SessionImpl session, TrackingWire wire) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!(session.isClosed() && wire.closed.get())) {
            if (System.nanoTime() > deadline) {
                fail("session is not closed: isClosed=" + session.isClosed() + ", wire closed=" + wire.closed.get());
            }
            Thread.sleep(10);
        }
    }

    private static void awaitWaiting(Thread thread) throws InterruptedException {
        while (thread.getState() != Thread.State.WAITING && thread.getState() != Thread.State.TIMED_WAITING) {
            Thread.sleep(10);
        }
    }

    @Test
    void shutdown_success() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var wire = new TrackingWire();
            wire.next(shutdownSucceeds());
            var session = new SessionImpl();
            session.connect(wire);

            session.shutdown(ShutdownType.GRACEFUL).get(5, TimeUnit.SECONDS);
            session.close();
            awaitClosed(session, wire);
        });
    }

    @Test
    void timeout_before_request_is_sent() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var wire = new TrackingWire();
            wire.next(shutdownSucceeds());
            var session = new SessionImpl();
            session.connect(wire);
            var release = holdDisposer(session);

            var future = session.shutdown(ShutdownType.GRACEFUL);
            long start = System.nanoTime();
            assertThrows(TimeoutException.class, () -> future.get(500, TimeUnit.MILLISECONDS));
            assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5));

            // the Session must be closed after the shutdown request is sent, although no one waits for its response
            session.close();
            release.set(true);
            awaitClosed(session, wire);
        });
    }

    @Test
    void send_fails_while_waiting() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var wire = new TrackingWire();
            wire.next(sendFails());
            var session = new SessionImpl();
            session.connect(wire);
            var release = holdDisposer(session);

            FutureResponse<Void> future = session.shutdown(ShutdownType.GRACEFUL);
            var result = new AtomicReference<Throwable>();
            var waiter = new Thread(() -> {
                try {
                    future.get();
                } catch (Throwable e) {
                    result.set(e);
                }
            });
            waiter.start();
            awaitWaiting(waiter);  // get() is waiting for the request to be sent
            release.set(true);
            waiter.join();
            assertEquals(IOException.class, result.get().getClass());

            // later get() does not wait either
            assertThrows(IOException.class, () -> future.get());

            session.close();
            awaitClosed(session, wire);
        });
    }

    @Test
    void send_fails_while_waiting_with_timeout() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var wire = new TrackingWire();
            wire.next(sendFails());
            var session = new SessionImpl();
            session.connect(wire);
            var release = holdDisposer(session);

            FutureResponse<Void> future = session.shutdown(ShutdownType.GRACEFUL);
            var result = new AtomicReference<Throwable>();
            var waiter = new Thread(() -> {
                try {
                    future.get(10, TimeUnit.SECONDS);
                } catch (Throwable e) {
                    result.set(e);
                }
            });
            waiter.start();
            awaitWaiting(waiter);
            release.set(true);
            waiter.join();
            // the cause, not a timeout
            assertEquals(IOException.class, result.get().getClass());

            session.close();
            awaitClosed(session, wire);
        });
    }
}
