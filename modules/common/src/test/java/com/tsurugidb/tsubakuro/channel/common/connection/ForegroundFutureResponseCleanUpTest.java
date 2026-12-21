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
package com.tsurugidb.tsubakuro.channel.common.connection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import javax.annotation.Nonnull;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import com.tsurugidb.tsubakuro.channel.common.connection.wire.Response;
import com.tsurugidb.tsubakuro.channel.common.connection.wire.ResponseProcessor;
import com.tsurugidb.tsubakuro.channel.common.connection.wire.impl.RecordingLink;
import com.tsurugidb.tsubakuro.exception.CoreServiceCode;
import com.tsurugidb.tsubakuro.exception.CoreServiceException;
import com.tsurugidb.tsubakuro.exception.ResponseTimeoutException;
import com.tsurugidb.tsubakuro.exception.ServerException;
import com.tsurugidb.tsubakuro.util.FutureResponse;
import com.tsurugidb.tsubakuro.util.ServerResource;
import com.tsurugidb.tsubakuro.util.Timeout;

/**
 * Tests that the server resource of a {@link ForegroundFutureResponse} closed before its response was received
 * is disposed of after the response arrives (tsurugi-issues#1718).
 */
class ForegroundFutureResponseCleanUpTest {

    private static final Duration TEST_TIMEOUT = Duration.ofSeconds(20);
    private static final byte[] HEADER = new byte[0];

    private final Disposer disposer = new Disposer();

    private boolean disposerTerminated = false;

    /** maps a response into a server resource, which counts down the latch when closed */
    private static class ResourceProcessor implements ResponseProcessor<ServerResource> {
        final CountDownLatch created = new CountDownLatch(1);
        final CountDownLatch closed = new CountDownLatch(1);

        @Override
        public ServerResource process(@Nonnull Response response) throws IOException, ServerException, InterruptedException {
            response.waitForMainResponse();
            created.countDown();
            return () -> closed.countDown();
        }
    }

    @AfterEach
    void terminateDisposer() throws Exception {
        if (!disposerTerminated) {
            disposer.registerDelayedClose(() -> true);
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void close_without_get() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var link = new RecordingLink();
            var processor = new ResourceProcessor();
            var channelResponse = link.send(HEADER, bytes("begin"));
            var future = new ForegroundFutureResponse<>(FutureResponse.returns(channelResponse), processor, disposer);

            future.close();
            assertEquals(2, link.sent().size());  // the request and its cancel

            // the server has created the resource and replies, but no one gets the future
            link.arrive(link.sent().get(0).slot(), bytes("ok"));
            assertTrue(processor.closed.await(10, TimeUnit.SECONDS), "the server resource is not disposed of");
        });
    }

    @Test
    void error_on_closing_abandoned_result_is_ignored() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var uncaught = new AtomicReference<Throwable>();
            disposer.setUncaughtExceptionHandler((t, e) -> uncaught.set(e));
            var link = new RecordingLink();
            var closeTried = new CountDownLatch(1);
            ResponseProcessor<ServerResource> processor = response -> {
                response.waitForMainResponse();
                return () -> {
                    // e.g. the query whose transaction was terminated in the meantime
                    closeTried.countDown();
                    throw new CoreServiceException(CoreServiceCode.ILLEGAL_STATE, "the request ended with an error");
                };
            };
            var channelResponse = link.send(HEADER, bytes("query"));
            var future = new ForegroundFutureResponse<>(FutureResponse.returns(channelResponse), processor, disposer);

            future.close();
            link.arrive(link.sent().get(0).slot(), bytes("ok"));
            assertTrue(closeTried.await(10, TimeUnit.SECONDS), "the result is not closed");

            disposerTerminated = true;
            disposer.registerDelayedClose(() -> true);
            disposer.join();
            assertEquals(null, uncaught.get());
        });
    }

    @Test
    void close_after_get_timed_out() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var link = new RecordingLink();
            var processor = new ResourceProcessor();
            var channelResponse = link.send(HEADER, bytes("begin"));
            var future = new ForegroundFutureResponse<>(FutureResponse.returns(channelResponse), processor, disposer);

            assertThrows(ResponseTimeoutException.class, () -> future.get(10, TimeUnit.MILLISECONDS));
            future.close();
            assertEquals(1, link.sent().size());  // not canceled

            link.arrive(link.sent().get(0).slot(), bytes("ok"));
            assertTrue(processor.closed.await(10, TimeUnit.SECONDS), "the server resource is not disposed of");
        });
    }

    @Test
    void close_after_get() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var link = new RecordingLink();
            var processor = new ResourceProcessor();
            var channelResponse = link.send(HEADER, bytes("begin"));
            var future = new ForegroundFutureResponse<>(FutureResponse.returns(channelResponse), processor, disposer);

            link.arrive(link.sent().get(0).slot(), bytes("ok"));
            try (var resource = future.get()) {
                // the caller owns the resource
            }
            future.close();
            assertEquals(1, link.sent().size());
            assertEquals(0, processor.closed.getCount());  // closed by the caller, once
        });
    }

    @Test
    void close_after_get_timed_out_and_get_again() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var link = new RecordingLink();
            var processor = new ResourceProcessor();
            var channelResponse = link.send(HEADER, bytes("begin"));
            var future = new ForegroundFutureResponse<>(FutureResponse.returns(channelResponse), processor, disposer);

            assertThrows(ResponseTimeoutException.class, () -> future.get(10, TimeUnit.MILLISECONDS));
            link.arrive(link.sent().get(0).slot(), bytes("ok"));
            var resource = future.get();
            future.close();  // the caller owns the resource, so the Disposer must not close it
            Thread.sleep(200);
            assertEquals(1, processor.closed.getCount());
            resource.close();
            assertEquals(0, processor.closed.getCount());
        });
    }

    @Test
    void server_resource_is_closed_while_waiting_for_response() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var link = new RecordingLink();
            var processor = new ResourceProcessor();
            var channelResponse = link.send(HEADER, bytes("begin"));
            var future = new ForegroundFutureResponse<>(FutureResponse.returns(channelResponse), processor, disposer);
            future.close();  // the Disposer keeps waiting for the response, which does not arrive yet

            // a server resource closed in the meantime must be processed without waiting for the response
            var resourceClosed = new CountDownLatch(1);
            disposer.add(() -> {
                resourceClosed.countDown();
                return true;
            });
            assertTrue(resourceClosed.await(5, TimeUnit.SECONDS), "the server resource is kept waiting");
            assertEquals(1, processor.created.getCount());

            link.arrive(link.sent().get(0).slot(), bytes("ok"));
            assertTrue(processor.closed.await(10, TimeUnit.SECONDS), "the server resource is not disposed of");
        });
    }

    @Test
    void wait_without_time_limit_while_session_is_alive() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var link = new RecordingLink();
            var processor = new ResourceProcessor();
            var channelResponse = link.send(HEADER, bytes("begin"));
            var future = new ForegroundFutureResponse<>(FutureResponse.returns(channelResponse), processor, disposer);

            future.close();
            Thread.sleep(1000);

            link.arrive(link.sent().get(0).slot(), bytes("ok"));
            assertTrue(processor.closed.await(10, TimeUnit.SECONDS), "the Disposer gave up while the session is alive");
        });
    }

    @Test
    void give_up_at_once_after_session_end_is_requested() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var uncaught = new AtomicReference<Throwable>();
            disposer.setUncaughtExceptionHandler((t, e) -> uncaught.set(e));
            var link = new RecordingLink();
            var processor = new ResourceProcessor();
            var channelResponse = link.send(HEADER, bytes("begin"));
            var future = new ForegroundFutureResponse<>(FutureResponse.returns(channelResponse), processor, disposer);

            future.close();
            Thread.sleep(500);  // the Disposer is waiting for the response
            disposer.registerDelayedShutdown(() -> { });
            assertTimeoutPreemptively(Duration.ofSeconds(1), () -> disposer.waitForEmpty(),
                    "the Disposer keeps waiting for the response after the session shutdown is requested");
            assertEquals(1, processor.created.getCount());

            disposerTerminated = true;
            disposer.registerDelayedClose(() -> true);
            disposer.join();
            assertEquals(null, uncaught.get());  // giving up is not an error
        });
    }

    @Test
    void give_up_at_once_after_session_end_is_requested_even_if_close_timeout_is_set() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var uncaught = new AtomicReference<Throwable>();
            disposer.setUncaughtExceptionHandler((t, e) -> uncaught.set(e));
            var link = new RecordingLink();
            var processor = new ResourceProcessor();
            var channelResponse = link.send(HEADER, bytes("begin"));
            var future = new ForegroundFutureResponse<>(FutureResponse.returns(channelResponse), processor, disposer);
            future.setCloseTimeout(new Timeout(10, TimeUnit.SECONDS, Timeout.Policy.ERROR));

            future.close();
            Thread.sleep(500);  // the Disposer is waiting for the response
            disposerTerminated = true;
            disposer.registerDelayedClose(() -> true);
            disposer.join(1000);
            assertFalse(disposer.isAlive(), "the Disposer keeps waiting for the response after the session close is requested");
            assertEquals(1, processor.created.getCount());
            assertEquals(null, uncaught.get());  // giving up is not an error
        });
    }

    @Test
    void give_up_waiting_for_response_after_close_timeout_while_session_is_alive() throws Exception {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var link = new RecordingLink();
            var processor = new ResourceProcessor();
            var channelResponse = link.send(HEADER, bytes("begin"));
            var future = new ForegroundFutureResponse<>(FutureResponse.returns(channelResponse), processor, disposer);
            future.setCloseTimeout(new Timeout(1, TimeUnit.SECONDS, Timeout.Policy.ERROR));

            future.close();
            disposer.waitForEmpty();  // returns after giving up, as the response never arrives
            assertEquals(1, processor.created.getCount());
        });
    }
}
