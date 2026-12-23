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

import java.io.IOException;
import java.text.MessageFormat;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.tsurugidb.tsubakuro.channel.common.connection.wire.Response;
import com.tsurugidb.tsubakuro.channel.common.connection.wire.ResponseProcessor;
import com.tsurugidb.tsubakuro.exception.ResponseTimeoutException;
import com.tsurugidb.tsubakuro.exception.ServerException;
import com.tsurugidb.tsubakuro.util.FutureResponse;
import com.tsurugidb.tsubakuro.util.Owner;
import com.tsurugidb.tsubakuro.util.Timeout;

/**
 * A {@link FutureResponse} that converts {@link Response} into specific type in foreground.
 * @param <V> the specified response type
 */
public class ForegroundFutureResponse<V> implements FutureResponse<V> {  // FIXME remove public
    static final Logger LOG = LoggerFactory.getLogger(ForegroundFutureResponse.class);

    private final FutureResponse<? extends Response> delegate;

    private final ResponseProcessor<? extends V> mapper;

    private final AtomicReference<Response> unprocessed = new AtomicReference<>();

    private final AtomicReference<V> result = new AtomicReference<>();

    private static final class AtomicClosed extends ReentrantLock {
        private final AtomicBoolean closedFlag = new AtomicBoolean(false);
        private final Condition closedCondition = newCondition();

        Boolean get() {
            lock();
            try {
                return closedFlag.get();
            } finally {
                unlock();
            }
        }
        void set() {
            lock();
            try {
                closedFlag.set(true);
                closedCondition.signalAll();
            } finally {
                unlock();
            }
        }
        Condition closedCondition() {
            return closedCondition;
        }
    }
    private final AtomicClosed closed = new AtomicClosed();
    private final AtomicBoolean closeOnce = new AtomicBoolean();

    private final AtomicBoolean gotton = new AtomicBoolean();

    /**
     * Whether get(timeout, unit) has timed out before the response was processed.
     * Then close() must dispose of the server resource, as the caller will not receive it.
     */
    private final AtomicBoolean getTimedOut = new AtomicBoolean();

    private Timeout closeTimeout = null;

    private final Disposer disposer;

    /**
     * The time to wait for the response in each cleanUp() call.
     * The Disposer calls cleanUp() again if the response has not arrived within this time.
     */
    private static final long CLEAN_UP_WAIT_MILLIS = 1;

    /**
     * When cleanUp() started to wait for the response, by System.nanoTime(), or null if not started.
     * Used for the close timeout. Accessed only by the Disposer thread.
     */
    private Long cleanUpStartedAt = null;

    /**
     * Creates a new instance.
     * @param delegate the decoration target
     * @param mapper the response mapper
     * @param disposer the disposer, can be null if mapper.isReturnsServerResource() == false
     */
    public ForegroundFutureResponse(
            @Nonnull FutureResponse<? extends Response> delegate,
            @Nonnull ResponseProcessor<? extends V> mapper,
            @Nullable Disposer disposer) {
        Objects.requireNonNull(delegate);
        Objects.requireNonNull(mapper);
        this.delegate = delegate;
        this.mapper = mapper;
        this.disposer = disposer;
    }

    @Override
    public synchronized V get() throws InterruptedException, IOException, ServerException {
        if (closed.get()) {
            throw new IOException("Future for " + mapper.toString() + " is already closed");
        }
        gotton.set(true);
        var mapped = result.get();
        if (mapped != null) {
            return mapped;
        }
        return processResult(getInternal(), Timeout.DISABLED);
    }

    @Override
    public synchronized V get(long timeout, TimeUnit unit)
            throws InterruptedException, IOException, ServerException, TimeoutException {
        if (timeout == 0 || unit == null) {
            return get();
        }
        if (closed.get()) {
            throw new IOException("Future for " + mapper.toString() + " is already closed");
        }
        gotton.set(true);
        var mapped = result.get();
        if (mapped != null) {
            return mapped;
        }
        try {
            return processResult(getInternal(timeout, unit), new Timeout(timeout, unit, Timeout.Policy.ERROR));
        } catch (ResponseTimeoutException e) {
            getTimedOut.set(true);
            throw e;
        }
    }

    private Owner<Response> getInternal() throws InterruptedException, IOException, ServerException {
        if (!mapper.isMainResponseRequired()) {
            return Owner.of(delegate.get());
        }
        try (Owner<Response> response = Owner.of(delegate.get())) {
            response.get().waitForMainResponse();
            return response.move();
        }
    }

    private Owner<Response> getInternal(long timeout, TimeUnit unit)
            throws InterruptedException, IOException, ServerException, TimeoutException {
        if (!mapper.isMainResponseRequired()) {
            return Owner.of(delegate.get(timeout, unit));
        }
        long timeoutMillis = Math.max(unit.toMillis(timeout), 2);
        long startTime = System.currentTimeMillis();
        try (Owner<Response> response = Owner.of(delegate.get(timeoutMillis, TimeUnit.MILLISECONDS))) {
            try {
                timeoutMillis = Math.max(timeoutMillis - (System.currentTimeMillis() - startTime), 2);
                response.get().waitForMainResponse(timeoutMillis, TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                unprocessed.set(response.release());
                throw new ResponseTimeoutException(e);
            }
            unprocessed.set(null);
            return response.move();
        }
    }

    private V processResult(@Nonnull Owner<Response> response, Timeout timeout) throws IOException, ServerException, InterruptedException {
//        assert response != null;    // comment out in order to prevent SpotBugs violation
        try (response) {
            V mapped;
            synchronized (this) {
                mapped = result.get();
                if (mapped != null) {
                    return mapped;
                }
                LOG.trace("mapping response: {}", response.get()); //$NON-NLS-1$
                mapped = mapper.process(response.get(), timeout);
                LOG.trace("response mapped: {}", mapped); //$NON-NLS-1$
                result.set(mapped);
            }
            // don't close the original response only if mapping was succeeded
            response.release();
            return mapped;
        }
    }

    @Override
    public boolean isDone() {
        if (result.get() != null) {
            return true;
        }
        try {
            var response = delegate.get();  // usually delegate is created by FutureResponse.wrap()
            return response.isMainResponseReady();
        } catch (IOException | ServerException | InterruptedException e) {
            return false;
        }
    }

    @Override
    public void setCloseTimeout(@Nullable Timeout timeout) {
        closeTimeout = timeout;
    }

    @Override
    public synchronized void close() throws IOException, ServerException, InterruptedException {
        if (closeOnce.getAndSet(true)) {
            return;
        }

        Exception exception = null;
        boolean neverGotten = !gotton.getAndSet(true);
        // get(timeout, unit) has timed out, and the response has not been received by any later get()
        boolean timedOut = !neverGotten && getTimedOut.get() && result.get() == null;
        if (neverGotten || timedOut) {
            try {
                // The request is not canceled if get(timeout, unit) has timed out:
                // the Disposer receives its response and disposes of the server resource.
                // A canceled begin of LTX or RTX can be left in the server (tsurugi-issues#1719).
                if (neverGotten) {
                    if (closeTimeout != null) {
                        delegate.get(closeTimeout.value(), closeTimeout.unit()).cancel();
                    } else {
                        delegate.get().cancel();
                    }
                }
            } catch (ServerException | IOException | InterruptedException | TimeoutException e) {
                exception = e;
            } finally {
                try {
                    if (mapper.isReturnsServerResource() && disposer != null) {
                        disposer.add(this);
                    }
                } catch (Exception e) {
                    exception = addSuppressed(exception, e);
                } finally {
                    try {
                        var up = unprocessed.getAndSet(null);
                        if (closeTimeout != null && up != null) {
                            up.setCloseTimeout(closeTimeout);
                        }
                        Owner.close(up);
                    } catch (ServerException | IOException | InterruptedException e) {
                        exception = addSuppressed(exception, e);
                    } finally {
                        try {
                            try (delegate) {
                                if (closeTimeout != null) {
                                    delegate.setCloseTimeout(closeTimeout);
                                }
                            }
                        } catch (ServerException | IOException | InterruptedException e) {
                            exception = addSuppressed(exception, e);
                        } finally {
                            closed.set();
                            throwException(exception);
                        }
                    }
                }
            }
        }
    }

    V cleanUp() throws InterruptedException, IOException, ServerException, TimeoutException {
        Response response = delegate.get();
        if (response != null) {
            close();
            closed.lock();
            try {
                while (!closed.get()) {  // in case another thread has executed close()
                    closed.closedCondition().await();
                }
            } finally {
                closed.unlock();
            }
            synchronized (this) {
                if (response.isMainResponseReady()) {
                    return processResult(Owner.of(response), Timeout.DISABLED);
                }
            }
            // The request has been sent and its response has not been received yet.
            // Receive it here, as no one else may: the server resource is created even if no one receives it,
            // and is left in the server until the session ends (tsurugi-issues#1718).
            if (waitForResponseInCleanUp(response)) {
                synchronized (this) {
                    if (response.isMainResponseReady()) {
                        return processResult(Owner.of(response), Timeout.DISABLED);
                    }
                }
            }
        }
        throw new AlreadyClosedException();
    }

    /**
     * Waits for the response for a short time, for cleanUp().
     * While the session is alive, waits without time limit, or within the close timeout if it is set.
     * Once the session close or shutdown is requested, gives up at once, whether the close timeout is set or not:
     * no one gets the result any more, and the server disposes of the resource when the session ends.
     * @param response the response
     * @return true if the response has arrived, false if the response is an error,
     *     which means no server resource has been created, if the link has been lost,
     *     or if the session close or shutdown has been requested
     * @throws TimeoutException if the response has not arrived yet, then the Disposer calls cleanUp() again
     * @throws IOException if the response has not arrived within the close timeout while the session is alive
     * @throws InterruptedException if interrupted while waiting for the response
     */
    private boolean waitForResponseInCleanUp(Response response) throws TimeoutException, IOException, InterruptedException {
        if (disposer == null || disposer.isSessionEndRequested()) {
            LOG.debug("give up waiting for reply to dispose of its result, as the session close or shutdown is requested"); //$NON-NLS-1$
            return false;
        }
        long now = System.nanoTime();
        if (cleanUpStartedAt == null) {
            cleanUpStartedAt = now;
        }
        if (closeTimeout != null) {
            long limitNanos = closeTimeout.unit().toNanos(closeTimeout.value());
            if (now - cleanUpStartedAt > limitNanos) {
                throw new IOException(MessageFormat.format(
                    "server does not reply the request within the close timeout ({0} ms)"
                    + " and give up waiting for reply to dispose of its result",
                    TimeUnit.NANOSECONDS.toMillis(limitNanos)));
            }
        }
        try {
            response.waitForMainResponse(CLEAN_UP_WAIT_MILLIS, TimeUnit.MILLISECONDS);
            return true;
        } catch (ResponseTimeoutException e) {
            throw new TimeoutException(e.getMessage());
        } catch (IOException | ServerException e) {
            // waitForMainResponse() takes the error out of the response
            LOG.trace("no server resource to dispose of, as the response is an error", e); //$NON-NLS-1$
            return false;
        }
    }

    static class AlreadyClosedException extends IOException {
        AlreadyClosedException() {
        }
    }

    private static Exception addSuppressed(Exception exception, Exception e) {
        if (exception == null) {
            exception = e;
        } else {
            exception.addSuppressed(e);
        }
        return exception;
    }

    private static void throwException(Exception exception) throws IOException, ServerException, InterruptedException {
        if (exception != null) {
            if (exception instanceof IOException) {
                throw (IOException) exception;
            }
            if (exception instanceof InterruptedException) {
                throw (InterruptedException) exception;
            }
            if (exception instanceof ServerException) {
                throw (ServerException) exception;
            }
            if (exception instanceof RuntimeException) {
                throw (RuntimeException) exception;
            }
            throw new AssertionError(exception);
        }
    }

    @Override
    public String toString() {
        return String.valueOf(delegate);
    }
}