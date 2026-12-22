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
package com.tsurugidb.tsubakuro.channel.common.connection.wire.impl;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.tsurugidb.framework.proto.FrameworkResponse;
import com.tsurugidb.tsubakuro.channel.common.connection.sql.ResultSetWire;

/**
 * A {@link Link} for tests, which records the requests sent,
 * and gives the responses registered by {@link #arrive(int, byte[])} one by one when they are pulled.
 * A response payload is given with a framework header put before it.
 */
public class RecordingLink extends Link {

    /**
     * A request sent.
     * @param slot the slot number
     * @param payload the payload
     */
    public static final class Sent {
        private final int slot;
        private final byte[] payload;

        Sent(int slot, byte[] payload) {
            this.slot = slot;
            this.payload = payload;
        }

        /**
         * Returns the slot number.
         * @return the slot number
         */
        public int slot() {
            return slot;
        }

        /**
         * Returns the payload.
         * @return the payload
         */
        public byte[] payload() {
            return payload;
        }
    }

    private final List<Sent> sent = Collections.synchronizedList(new ArrayList<>());
    private final ConcurrentLinkedQueue<Runnable> arrivals = new ConcurrentLinkedQueue<>();

    @Override
    protected void doSend(int s, byte[] frameHeader, byte[] payload, ChannelResponse channelResponse) {
        sent.add(new Sent(s, payload));
    }

    /**
     * Returns the requests sent, including cancel requests.
     * @return the requests sent
     */
    public List<Sent> sent() {
        synchronized (sent) {
            return new ArrayList<>(sent);
        }
    }

    /**
     * Registers the response to be given when a message is pulled next.
     * @param slot the slot number of the request
     * @param payload the response payload
     */
    public void arrive(int slot, byte[] payload) {
        var message = withFrameworkHeader(payload);
        arrivals.add(() -> push(slot, message));
    }

    /**
     * Gives the response at once, as if it were pulled.
     * @param slot the slot number of the request
     * @param payload the response payload
     */
    public void receive(int slot, byte[] payload) {
        push(slot, withFrameworkHeader(payload));
    }

    private static byte[] withFrameworkHeader(byte[] payload) {
        var header = FrameworkResponse.Header.newBuilder()
                .setPayloadType(FrameworkResponse.Header.PayloadType.SERVICE_RESULT)
                .build();
        try (var buffer = new ByteArrayOutputStream()) {
            header.writeDelimitedTo(buffer);
            buffer.write(payload);
            return buffer.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public boolean doPull(long t, TimeUnit u) throws TimeoutException {
        long deadline = (t == 0) ? Long.MAX_VALUE : System.nanoTime() + u.toNanos(t);
        while (true) {
            var arrival = arrivals.poll();
            if (arrival != null) {
                arrival.run();
                return true;
            }
            if (System.nanoTime() >= deadline) {
                throw new TimeoutException("no response has arrived (RecordingLink)");
            }
            try {
                Thread.sleep(1);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new TimeoutException("interrupted (RecordingLink)");
            }
        }
    }

    @Override
    public ResultSetWire createResultSetWire() {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean isAlive() {
        return true;
    }

    @Override
    public String linkLostMessage() {
        return "link lost (RecordingLink)";
    }

    @Override
    public void close() {
    }
}
