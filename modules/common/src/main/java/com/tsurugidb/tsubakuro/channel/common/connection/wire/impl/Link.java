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

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import com.tsurugidb.tsubakuro.channel.common.connection.sql.ResultSetWire;
import com.tsurugidb.tsubakuro.util.ServerResource;
import com.tsurugidb.tsubakuro.util.Timeout;

/**
 * An abstract class that represents a link to the server.
 */
public abstract class Link implements ServerResource {
    private static final int RESPONSE_BOX_SIZE = Byte.MAX_VALUE;
    private static final int RESPONSE_BOX_URGENT_SIZE = 2;

    private final AtomicBoolean useLink = new AtomicBoolean();
    private final Lock lock = new ReentrantLock();
    private final Condition response = lock.newCondition();
    private final AtomicLong receivedMessageNumber = new AtomicLong(0L);
    private ResponseBox responseBox = new ResponseBox(this, RESPONSE_BOX_SIZE, RESPONSE_BOX_URGENT_SIZE);

    /**
     * The close timeout unit.
     */
    protected TimeUnit closeTimeUnit;

    /**
     * The close timeout in closeTimeUnit.
     */
    protected AtomicLong closeTimeout = new AtomicLong(0L);

    /**
     * The session ID assigned to this link.
     */
    protected long sessionId;

    /**
     * Getter of the receivedMessageNumber.
     * @return receivedMessageNumber
     **/
    public long messageNumber() {
        return receivedMessageNumber.longValue();
    }

    /**
     * Pull a response message from this link.
     * @param checkedMessageNumber up until the message on that number, the caller checked
     * @param t the timeout value
     * @param u the timeout unit
     * @throws TimeoutException if Timeout error was occurred while pulling response message,
     *      which won't be occured when t is 0
     * @throws IOException if I/O error was occurred while pulling response message
     */
    public void pullMessage(long checkedMessageNumber, long t, TimeUnit u) throws TimeoutException, IOException {
        while (true) {
            if (!useLink.getAndSet(true)) {
                lock.lock();
                try {
                    if (receivedMessageNumber.longValue() > checkedMessageNumber) {
                        useLink.set(false);
                        response.signalAll();
                        return;
                    }
                } finally {
                    lock.unlock();
                }
                try {
                    if (!doPull(t, u)) {
                        throw new IOException(linkLostMessage());
                    }
                    receivedMessageNumber.incrementAndGet();
                } catch (IOException | TimeoutException e) {
                    throw e;
                } finally {
                    useLink.set(false);
                }
                lock.lock();
                try {
                    response.signalAll();
                } finally {
                    lock.unlock();
                }
            } else {
                lock.lock();
                try {
                    if (receivedMessageNumber.longValue() > checkedMessageNumber) {
                        return;
                    }
                    if (!useLink.get()) {
                        continue;
                    }
                    try {
                        if (t == 0) {
                            response.await();
                        } else {
                            if (!response.await(t, u)) {
                                throw new TimeoutException("any response has not arrived within the specified time (" + t + " " + u + ")");
                            }
                        }
                    } catch (InterruptedException e) {
                        continue;
                    }
                } finally {
                    lock.unlock();
                }
            }
        }
    }

    /**
     * Send a request message via this link to the server.
     * An exception raised here is to be stored in the channelResponse.
     * @param frameHeader the frameHeader of the request
     * @param payload the payload of the request
     * @return a channelResponse that stores a response for the request
     */
    public ChannelResponse send(byte[] frameHeader, byte[] payload) {
        return responseBox.register(frameHeader, payload);
    }

    /**
     * Send an urgent request message via this link to the server.
     * An exception raised here is to be stored in the channelResponse.
     * @param frameHeader the frameHeader of the request
     * @param payload the payload of the request
     * @return a channelResponse that stores a response for the request
     * @throws IOException if I/O error was occurred while sending request message
     */
    public ChannelResponse sendUrgent(byte[] frameHeader, byte[] payload) throws IOException {
        return responseBox.registerUrgent(frameHeader, payload);
    }

    void sendInternal(int s, byte[] frameHeader, byte[] payload, ChannelResponse channelResponse) {
        doSend(s, frameHeader, payload, channelResponse);
    }

    /**
     * Send a request message via this link to the server.
     * @param s the slot number
     * @param frameHeader the frameHeader of the request
     * @param payload the payload of the request
     * @param channelResponse the ChannelResponse that stores a response for the request
     */
    protected abstract void doSend(int s, byte[] frameHeader, byte[] payload, ChannelResponse channelResponse);

    /**
     * Create a ResultSetWire without a name, meaning that this link is not connected
     * @return ResultSetWire
     * @throws IOException if I/O error was occurred while creating a ResultSetWire
     */
    public abstract ResultSetWire createResultSetWire() throws IOException;

    /**
     * Getter of the sessionId.
     * @return sessionId
     **/
    public long sessionId() {
        return sessionId;
    }

    /**
     * Sets close timeout.
     * @param t the timeout
     */
    public void setCloseTimeout(Timeout t) {
        closeTimeout.set(t.value());
        closeTimeUnit = t.unit();
    }

    /**
     * Pull a response message from this link.
     * @param t the timeout value
     * @param u the timeout unit
     * @return true if the pull is successful, otherwise false
     * @throws TimeoutException if Timeout error was occurred while pulling response message,
     *      which won't be occured when t is 0
     * @throws IOException if I/O error was occurred while pulling response message
     */
    public abstract boolean doPull(long t, TimeUnit u) throws TimeoutException, IOException;

    /**
     * Provide dead/alive information of this link
     * @return true when the link is alive
     */
    public abstract boolean isAlive();

    /**
     * Provide error message for link disconnection.
     * @return a String describing the situation of link disconnection
     */
    public abstract String linkLostMessage();

    // bridge methods for ResponseBox
    /**
     * Push a response message to the response box.
     * @param slot the slot number
     * @param payload the payload of the response message
     */
    protected void push(int slot, byte[] payload) {
        responseBox.push(slot, payload);
    }
    /**
     * Push a response message to the head of the response box.
     * @param slot the slot number
     * @param payload the payload of the response message
     * @param resultSetWire the ResultSetWire associated with this response message
     */
    protected void pushHead(int slot, byte[] payload, ResultSetWire resultSetWire) {
        responseBox.pushHead(slot, payload, resultSetWire);
    }
    /**
     * Close this link.
     * @param intentionalClose if true, intentional close is performed
     */
    protected void doClose(boolean intentionalClose) {
        responseBox.doClose(intentionalClose);
    }

    /**
     * Returns the response box size, used in iceaxe-testing.
     * @return response box size
     */
    public static int responseBoxSize() {
        return RESPONSE_BOX_SIZE;
    }

    /**
     * Prepares the link for shutdown by purging the request queue that stores
     * requests that could not be assigned a slot. This method is used to ensure that
     * all pending requests are canceled before shutdown, preventing situations
     * where waiting for a response that never comes.
     */
    void prepareForShutdown() {
        responseBox.purgeQueue();
    }

    // to suppress spotbug error
    long value() {
        return this.closeTimeout.longValue();
    }
    TimeUnit unit() {
        return this.closeTimeUnit;
    }

    // for diagnostic
    String diagnosticInfo() {
        return responseBox.diagnosticInfo();
    }
}
