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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.protobuf.Message;
import com.tsurugidb.core.proto.CoreRequest;
import com.tsurugidb.core.proto.CoreResponse;
import com.tsurugidb.tsubakuro.channel.common.connection.Credential;
import com.tsurugidb.tsubakuro.channel.common.connection.Disposer; 
import com.tsurugidb.tsubakuro.channel.common.connection.ForegroundFutureResponse;  // FIXME move Session.java to com.tsurugidb.tsubakuro.channel.common
import com.tsurugidb.tsubakuro.channel.common.connection.wire.MainResponseProcessor;
import com.tsurugidb.tsubakuro.channel.common.connection.wire.Response;
import com.tsurugidb.tsubakuro.channel.common.connection.wire.ResponseProcessor;
import com.tsurugidb.tsubakuro.channel.common.connection.wire.Wire;
import com.tsurugidb.tsubakuro.channel.common.connection.wire.impl.WireImpl;
import com.tsurugidb.tsubakuro.common.BlobInfo;
import com.tsurugidb.tsubakuro.common.BlobTransferMedium;
import com.tsurugidb.tsubakuro.common.BlobTransferType;
import com.tsurugidb.tsubakuro.common.BlobPathMapping;
import com.tsurugidb.tsubakuro.common.LargeObjectClient;
import com.tsurugidb.tsubakuro.common.ServerBlobInfo;
import com.tsurugidb.tsubakuro.common.Session;
import com.tsurugidb.tsubakuro.common.ShutdownType;
import com.tsurugidb.tsubakuro.exception.CoreServiceCode;
import com.tsurugidb.tsubakuro.exception.CoreServiceException;
import com.tsurugidb.tsubakuro.exception.ResponseTimeoutException;
import com.tsurugidb.tsubakuro.exception.ServerException;
import com.tsurugidb.tsubakuro.sql.impl.SqlServiceStub;
import com.tsurugidb.tsubakuro.util.ByteBufferInputStream;
import com.tsurugidb.tsubakuro.util.FutureResponse;
import com.tsurugidb.tsubakuro.util.ServerResource;
import com.tsurugidb.tsubakuro.util.Timeout;

/**
 * SessionImpl type.
 */
public class SessionImpl implements Session {
    static final Logger LOG = LoggerFactory.getLogger(SessionImpl.class);

    /**
     * The Core service ID.
     */
    public static final int SERVICE_ID = Constants.SERVICE_ID_ROUTING;

    private final ServiceShelf services = new ServiceShelf();
    private final AtomicBoolean cleanUpFinished = new AtomicBoolean(false);
    private final AtomicBoolean closeCleanUpRegistered = new AtomicBoolean(false);
    private final BlobPathMapping blobPathMapping;
    private final BlobTransferType blobTransferType;
    private final URI blobRelayEndpoint;
    private final Disposer disposer = new Disposer();

    private static final class AtomicCompleted extends ReentrantLock {
        private final AtomicBoolean flag = new AtomicBoolean(false);
        private final Condition empty = newCondition();

        Boolean get() {
            lock();
            try {
                return flag.get();
            } finally {
                unlock();
            }
        }
        void set() {
            lock();
            try {
                flag.set(true);
                empty.signalAll();
            } finally {
                unlock();
            }
        }
        Condition emptyCondition() {
            return empty;
        }
    }
    private final AtomicCompleted completed = new AtomicCompleted();

    private Wire wire;
    private LargeObjectClient largeObjectClient;
    private Timeout closeTimeout;

    /**
     * The number of close requests.
     * As there are cases where multiple close requests occur in parallel,
     * use AtomicInteger to keep track of the number of close requests.
     * When the Session is closed, the value is set to SESSION_CLOSED.
     */
    private final AtomicInteger closed = new AtomicInteger(0);

    /**
     * The value indicating that the Session is closed.
     */
    private static final int SESSION_CLOSED = -1;

    /**
     * The keep alive interval in milliseconds.
     */
    public static final int KEEP_ALIVE_INTERVAL = 60000;
    private final Timer keepAliveTimer = new Timer(true);
    private boolean doKeepAlive = false;

    /**
     * The keep alive task.
     * This task is used to send a keep alive message to the server periodically.
     * It is used to keep the session alive.
     */
    private class KeepAliveTask extends TimerTask {
        final Timer timer;

        KeepAliveTask(Timer timer) {
            this.timer = timer;
        }

        @Override
        public void run() {
            try {
                if (closed.get() != SESSION_CLOSED) {
                    updateExpirationTime().get();
                } else {
                    timer.cancel();
                }
            } catch (ServerException | IOException | InterruptedException ex) {
                timer.cancel();
            }
        }
    }

    /**
     * Creates a new instance, exist for SessionBuilder.
     * @param doKeepAlive activate keep alive chore when doKeepAlive is true
     * @param blobPathMapping path mapping used when passing blobs using file
     * @param blobTransferType the BlobTransferType to use for this session
     * @param blobRelayEndpoint the blob relay endpoint specified separately; if null, URI provided from the server will be used
     */
    public SessionImpl(boolean doKeepAlive, @Nullable BlobPathMapping blobPathMapping, @Nonnull BlobTransferType blobTransferType, @Nullable URI blobRelayEndpoint) {
        this.wire = null;
        this.doKeepAlive = doKeepAlive;
        this.blobPathMapping = blobPathMapping;
        this.largeObjectClient = null;  // wire is not connected yet, so largeObjectClient is not initialized yet
        this.blobTransferType = blobTransferType;
        this.blobRelayEndpoint = blobRelayEndpoint;
        checkBlogPathMapping();
    }

    private void checkBlogPathMapping() {
        if (blobPathMapping != null) {
            for (var e: blobPathMapping.getOnSend()) {
                if (!e.getServerPath().startsWith("/")) {
                    throw new IllegalArgumentException("server path must be absolute");
                }

            }
            for (var e: blobPathMapping.getOnReceive()) {
                if (!e.getServerPath().startsWith("/")) {
                    throw new IllegalArgumentException("server path must be absolute");
                }
            }
        }
    }

    /**
     * Creates a new instance with doKeepAlive is false and blobPathMapping is null, exist for tests.
     */
    public SessionImpl() {
        this(false, null, BlobTransferType.DEFAULT, null);
        this.wire = null;
        this.largeObjectClient = null;  // wire is not connected yet, so largeObjectClient is not initialized yet
    }

    /**
     * Creates a new instance.
     * @deprecated use SessionImpl() after connect(wire)
     * @param wire the underlying wire
     */
    @Deprecated(since = "1.8.0")
    public SessionImpl(@Nonnull Wire wire) {
        Objects.requireNonNull(wire);
        this.wire = wire;
        this.doKeepAlive = false;
        this.blobPathMapping = null;
        this.blobTransferType = BlobTransferType.DEFAULT;
        this.largeObjectClient = getLargeObjectClient(wire.getBlobTransferMedium());
        this.blobRelayEndpoint = null;
    }

    /**
     * Returns the Disposer. for SqlServiceStubImpl only
     * @return the Disposer
     */
    public Disposer disposer() {
        return disposer;
    }

    @Override
    public void connect(@Nonnull Wire sessionWire) {
        wire = sessionWire;
        largeObjectClient = getLargeObjectClient(wire.getBlobTransferMedium());
        if (doKeepAlive) {
            keepAliveTimer.scheduleAtFixedRate(new KeepAliveTask(keepAliveTimer), KEEP_ALIVE_INTERVAL, KEEP_ALIVE_INTERVAL);
        }
    }

     private LargeObjectClient getLargeObjectClient(@Nullable BlobTransferMedium blobTransferMedium) {
        if (blobTransferMedium == null) {
            return new LargeObjectClientVoid();
        }
        switch (blobTransferMedium.getBlobTransferType()) {
        case DOES_NOT_USE:
            if (blobTransferType == BlobTransferType.DEFAULT || blobTransferType == BlobTransferType.DOES_NOT_USE) {
                return new LargeObjectClientVoid();
            }
            throw new IllegalStateException("Requested BlobTransferType " + blobTransferType + " is not available: server returned DOES_NOT_USE");
        case RELAY:
            var parameters = blobTransferMedium.getParameters();
            String sessionId = parameters.get("sessionId");
            String endpoint = blobRelayEndpoint != null ? blobRelayEndpoint.toString() : parameters.get("endpoint");
            if (sessionId == null || endpoint == null) {
                throw new IllegalArgumentException("sessionId and endpoint parameters are required for RELAY BlobTransferType");
            }
            boolean secure = parameters.get("secure") != null;
            String chunkSize = parameters.get("stream_chunk_size");
            if (chunkSize != null) {
                try {
                    long chunkSizeLong = Long.parseLong(chunkSize);
                    if (chunkSizeLong <= 0) {
                        throw new IllegalArgumentException("stream_chunk_size must be a positive integer");
                    }
                    return new LargeObjectClientRelay(sessionId, endpoint, secure, chunkSizeLong);
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("stream_chunk_size must be a valid long integer", e);
                }
            }
            return new LargeObjectClientRelay(sessionId, endpoint, secure, 1024 * 1024);
        case PRIVILEGED:
            return new LargeObjectClientPrivileged(wire, blobPathMapping);
        case DEFAULT:
        default:
            throw new IllegalArgumentException("Unsupported BlobTransferType: " + blobTransferMedium.getBlobTransferType());
        }
    }

    @Override
    public <R> FutureResponse<R> send(
            int serviceId,
            @Nonnull byte[] payload,
            @Nonnull ResponseProcessor<R> processor) throws IOException {
        Objects.requireNonNull(payload);
        Objects.requireNonNull(processor);
        FutureResponse<? extends Response> future = wire.send(serviceId, payload);
        return convert(future, processor);
    }

    @Override
    public <R> FutureResponse<R> send(
            int serviceId,
            @Nonnull ByteBuffer payload,
            @Nonnull ResponseProcessor<R> processor) throws IOException {
        Objects.requireNonNull(payload);
        Objects.requireNonNull(processor);
        FutureResponse<? extends Response> future = wire.send(serviceId, payload);
        return convert(future, processor);
    }

    @Override
    public <R> FutureResponse<R> send(
        int serviceId,
        @Nonnull ByteBuffer payload,
        @Nonnull List<? extends BlobInfo> blobs,
        @Nonnull ResponseProcessor<R> processor) throws IOException {
            Objects.requireNonNull(payload);
            Objects.requireNonNull(blobs);
            Objects.requireNonNull(processor);
            FutureResponse<? extends Response> future = wire.send(serviceId, payload, handleBlobs(blobs));
            return convert(future, processor);
        }

    private List<ServerBlobInfo> handleBlobs(@Nonnull List<? extends BlobInfo> blobs) throws IOException {
        var list = new ArrayList<ServerBlobInfo>();
        for (var blob : blobs) {
            if (blob.getPath().isPresent()) {
                // apply blob path mapping if the blob has a file path
                try {
                    var largeObjectInfo = largeObjectClient.upload(blob.getPath().get()).get();
                    if (largeObjectInfo == null) {
                        throw new IllegalStateException("LargeObjectInfo is null for blob path: " + blob.getPath().get());
                    }
                    switch (largeObjectInfo.getInfoType()) {
                        case SERVER_PATH:
                            list.add(new ServerBlobInfo(blob.getChannelName(), largeObjectInfo.getServerPath()));
                            break;
                        case BLOB_RELAY_REFERENCE:
                            list.add(new ServerBlobInfo(blob.getChannelName(), largeObjectInfo.getBlobRelayReference()));
                            break;
                        default:
                            throw new IllegalStateException("Unknown LargeObjectInfo type: " + largeObjectInfo.getInfoType());
                    }
                } catch (ServerException | InterruptedException e) {
                    throw new AssertionError("Never occur: LargeObjectClient.upload(Path) for SERVER_PATH and BLOB_RELAY_REFERENCE case", e);
                }
            } else if (blob.getServerPath().isPresent()) {
                // if the blob does not have a file path but has a server path, use it directly
                list.add(new ServerBlobInfo(blob.getChannelName(), blob.getServerPath().get()));
            } else if (blob.getBlobRelayReference().isPresent()) {
                // if the blob does not have a file path but has a BlobRelayReference, use it directly
                list.add(new ServerBlobInfo(blob.getChannelName(), blob.getBlobRelayReference().get()));
            } else {
                throw new IllegalArgumentException("Blob must have either a file path, a server path, or a BlobRelayReference");
            }
        }
        return list;
    }

    private <R> FutureResponse<R> convert(
            @Nonnull FutureResponse<? extends Response> response,
            @Nonnull ResponseProcessor<R> processor) {
        assert response != null;
        assert processor != null;
        return new ForegroundFutureResponse<>(response, processor, disposer);
    }

    private static CoreRequest.Request.Builder newRequest() {
        return CoreRequest.Request.newBuilder()
                .setServiceMessageVersionMajor(Session.SERVICE_MESSAGE_VERSION_MAJOR)
                .setServiceMessageVersionMinor(Session.SERVICE_MESSAGE_VERSION_MINOR);
    }

    @Override
    public FutureResponse<Instant> getAuthenticationExpirationTime() throws IOException {
        return wire.getAuthenticationExpirationTime();
    }

    @Override
    public FutureResponse<Void> updateAuthentication(@Nonnull Credential credential) throws IOException {
        Objects.requireNonNull(credential);
        return wire.updateAuthentication(credential);
    }

    static class UpdateExpirationTimeProcessor implements MainResponseProcessor<Void> {
        @Override
        public Void process(@Nonnull ByteBuffer payload) throws IOException, ServerException, InterruptedException {
            var message = CoreResponse.UpdateExpirationTime.parseDelimitedFrom(new ByteBufferInputStream(payload));
            LOG.trace("receive: {}", message); //$NON-NLS-1$
            switch (message.getResultCase()) {
            case SUCCESS:
                return null;

            case UNKNOWN_ERROR:
                throw newUnknown(message.getUnknownError());

            default:
                break;
            }
            throw new AssertionError(); // may not occur
        }
    }

    private <R> FutureResponse<R> sendUrgent(
        int serviceId,
        @Nonnull byte[] payload,
        @Nonnull ResponseProcessor<R> processor) throws IOException {
        Objects.requireNonNull(payload);
        Objects.requireNonNull(processor);
        if (wire instanceof WireImpl) {
            FutureResponse<? extends Response> future = ((WireImpl) wire).sendUrgent(serviceId, payload);
            return convert(future, processor);
        }
        FutureResponse<? extends Response> future = wire.send(serviceId, payload);
        return convert(future, processor);
    }

    @Override
    public FutureResponse<Void> updateExpirationTime() throws IOException {
        return sendUrgent(
            SERVICE_ID,
            toDelimitedByteArray(newRequest()
                .setUpdateExpirationTime(CoreRequest.UpdateExpirationTime.newBuilder())
                .build()),
            new UpdateExpirationTimeProcessor().asResponseProcessor());
    }

    @Override
    public FutureResponse<Void> updateExpirationTime(long t, @Nonnull TimeUnit u) throws IOException {
        return sendUrgent(
            SERVICE_ID,
            toDelimitedByteArray(newRequest()
                .setUpdateExpirationTime(CoreRequest.UpdateExpirationTime.newBuilder()
                    .setExpirationTime(u.toMillis(t)))
                .build()),
            new UpdateExpirationTimeProcessor().asResponseProcessor());
    }

    @Override
    public FutureResponse<Optional<String>> getUserName() throws IOException {
        if (wire instanceof WireImpl) {
            return ((WireImpl) wire).getUserName();
        }
        // if wire is not WireImpl, it does not support getUserName
        LOG.warn("getUserName is not supported by the wire: {}", wire.getClass().getName());
        // return empty Optional
        return FutureResponse.returns(Optional.empty());
    }

    @Override
    public LargeObjectClient getLargeObjectClient() {
        return largeObjectClient;
    }

    static class ShutdownProcessor implements MainResponseProcessor<Void> {
        @Override
        public Void process(@Nonnull ByteBuffer payload) throws IOException, ServerException, InterruptedException {
            // No error checking is performed here,
            // as only core diagnostic errors can occur for shutdown requests.
            var message = CoreResponse.Shutdown.parseDelimitedFrom(new ByteBufferInputStream(payload));
            LOG.trace("receive: {}", message); //$NON-NLS-1$
            return null;
        }
    }

    class ShutdownCleanUp implements FutureResponse<Void>, Disposer.DelayedShutdown {
        private final ShutdownType type;
        private volatile FutureResponse<Void> future = null;
        private final Lock lock = new ReentrantLock();
        private final Condition futureCondition = lock.newCondition();
        private volatile Exception exception = null;

        /**
         * The exception thrown while sending the shutdown request, guarded by lock.
         * Unlike exception, it is kept after it is thrown, so that later get() do not wait for the request.
         */
        private IOException sendFailure = null;

        /**
         * Whether a get() timed out before the shutdown request was sent, guarded by lock.
         * Then no one may call get() again, so the request is sent without being counted in closed:
         * otherwise closed never goes back to 0, and the Session is never closed.
         */
        private boolean abandoned = false;

        /**
         * Whether this has been counted in closed and has not been released by doClose(1) yet, guarded by lock.
         */
        private boolean counted = false;

        ShutdownCleanUp(ShutdownType type) {
            this.type = type;
        }
        @Override
        public void process() throws IOException {
            lock.lock();
            try {
                if (future != null) {
                    return;
                }
                if (sendFailure != null) {
                    throw sendFailure;
                }
                while (true) {
                    int expected = closed.get();
                    if (expected == SESSION_CLOSED) {
                        future = FutureResponse.returns(null);
                        futureCondition.signalAll();
                        return;
                    }
                    if (abandoned || closed.compareAndSet(expected, expected + 1)) {
                        break;
                    }
                }
                counted = !abandoned;
                try {
                    if (wire instanceof WireImpl) {
                        ((WireImpl) wire).prepareForShutdown();
                    }
                    future = sendUrgent(
                        SERVICE_ID,
                            toDelimitedByteArray(newRequest()
                                .setShutdown(CoreRequest.Shutdown.newBuilder().setType(type.type()))
                                .build()),
                        new ShutdownProcessor().asResponseProcessor());
                } catch (IOException | RuntimeException ex) {
                    // no request is in flight, so the Session can be closed
                    if (counted) {
                        counted = false;
                        closed.decrementAndGet();  // cannot be SESSION_CLOSED, as this has been counted in it
                    }
                    sendFailure = (ex instanceof IOException) ? (IOException) ex : new IOException(ex);
                    throw ex;
                } finally {
                    // wake up the waiting threads even if the request could not be sent
                    futureCondition.signalAll();
                }
            } finally {
                lock.unlock();
            }
        }

        @Override
        public Void get() throws IOException, ServerException, InterruptedException {
            try {
                return get(0, null);
            } catch (TimeoutException e) {
                throw new AssertionError(e);
            }
        }
        @Override
        public Void get(long timeout, TimeUnit unit) throws IOException, ServerException, InterruptedException, TimeoutException {
            throwException();  // return if exception is null, otherwise throw it
            // as with the other FutureResponses, timeout 0 (or no unit) means that no timeout is applied
            boolean timed = (timeout != 0 && unit != null);
            long remaining = timed ? unit.toNanos(timeout) : 0;
            long deadline = System.nanoTime() + remaining;
            FutureResponse<Void> sent;
            lock.lock();
            try {
                while (future == null) {
                    if (sendFailure != null) {
                        throw sendFailure;
                    }
                    try {
                        if (timed) {
                            if (remaining <= 0) {
                                abandoned = true;
                                throw new TimeoutException("shutdown request has not been sent within the specified time (" + timeout + " " + unit + ")");
                            }
                            remaining = futureCondition.awaitNanos(remaining);
                        } else {
                            futureCondition.await();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                }
                sent = future;
            } finally {
                lock.unlock();
            }
            try {
                if (timed) {
                    // the time spent waiting for the future is included in the timeout;
                    // at least 1 ns, as 0 would mean no timeout
                    sent.get(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                } else {
                    sent.get();
                }
            } catch (IOException | ServerException | InterruptedException | TimeoutException ex) {
                addSuppressed(ex);
            }
            boolean release;
            lock.lock();
            try {
                // release only once, even if get() is called more than once
                release = counted;
                counted = false;
            } finally {
                lock.unlock();
            }
            if (release) {
                try {
                    doClose(1);
                } catch (IOException | ServerException | InterruptedException ex) {
                    addSuppressed(ex);
                }
            }
            throwException();
            return null;
        }
        @Override
        public boolean isDone() {
            if (future == null) {
                return false;
            }
            return future.isDone();
        }
        @Override
        public void close() throws IOException, ServerException, InterruptedException {
            process();  // does nothing if the request has already been sent
            future.close();
        }

        private void addSuppressed(Exception exceptionNew) {
            if (exception == null) {
                exception = exceptionNew;
            } else {
                exception.addSuppressed(exceptionNew);
            }
        }

        private void throwException() throws IOException, ServerException, InterruptedException {
            if (exception != null) {
                try {
                    if (exception instanceof IOException) {
                        throw (IOException) exception;
                    }
                    if (exception instanceof ServerException) {
                        throw (ServerException) exception;
                    }
                    if (exception instanceof TimeoutException) {
                        throw new ResponseTimeoutException(exception);
                    }
                    if (exception instanceof InterruptedException) {
                        throw (InterruptedException) exception;
                    }
                    if (exception instanceof RuntimeException) {
                        throw (RuntimeException) exception;
                    }
                    throw new AssertionError(exception);
                } finally {
                    exception = null;
                }
            }
        }
    }

    @Override
    public synchronized FutureResponse<Void> shutdown(@Nonnull ShutdownType type) throws IOException {
        Objects.requireNonNull(type);
        if (closed.get() != SESSION_CLOSED) {
            cleanServiceStub();
            ShutdownCleanUp shutdownCleanUp = new ShutdownCleanUp(type);
            disposer.registerDelayedShutdown(shutdownCleanUp);
            return shutdownCleanUp;
        }
        return FutureResponse.returns(null);
    }

    @Override
    public BlobTransferMedium getBlobTransferMedium() {
        return wire.getBlobTransferMedium();
    }

    @Override
    public void setCloseTimeout(@Nonnull Timeout timeout) {
        closeTimeout = timeout;
        services.setCloseTimeout(timeout);
    }

    @Override
    public Timeout getCloseTimeout() {
        return closeTimeout;
    }

    class CloseCleanUp implements Disposer.DelayedClose {
        @Override
        public boolean delayedClose() throws ServerException, IOException, InterruptedException {
            doClose(0);
            return true;
        }
    }

    /**
     * Close the Session
     */
    @Override
    public void close() throws ServerException, IOException, InterruptedException {
        if (!closeCleanUpRegistered.getAndSet(true)) {
            cleanServiceStub();
            disposer.registerDelayedClose(new CloseCleanUp());
        }
    }

    private void cleanServiceStub() throws IOException {
        if (!cleanUpFinished.getAndSet(true)) {
            // take care of the serviceStubs
            if (closeTimeout != null) {
                services.setCloseTimeout(closeTimeout);
            }
            for (var se : services.entries()) {
                try {
                    se.close();
                    services.remove(se);
                } catch (ServerException | InterruptedException ex) {
                    throw new IOException(ex);
                }
            }
        }
    }

    private void doClose(int d) throws ServerException, IOException, InterruptedException {
        while (true) {
            int expected = closed.get();
            if (expected == SESSION_CLOSED) {
                return;
            }
            if (expected > d) {
                if (d == 0) {
                    return;
                }
                if (closed.compareAndSet(expected, expected - d)) {
                    return;
                }
            }
            if (expected == d) {
                try {
                    if (closed.compareAndSet(expected, SESSION_CLOSED)) {
                        keepAliveTimer.cancel();  // does not throw any exception
                        try {
                            wireClose();
                        } finally {
                            if (largeObjectClient != null) {
                                largeObjectClient.close();
                            }
                        }
                        close();                  // in case close() is not called yet, and thus disposer is not terminated yet
                        return;
                    }
                } finally {
                    completed.set();
                }
            }
        }
    }

    @Override
    public boolean isClosed() {
        return completed.get();
    }

    private void wireClose()  throws ServerException, IOException, InterruptedException {
        // take care of the wire
        if (wire != null) {
            if (closeTimeout != null) {
                wire.setCloseTimeout(closeTimeout);
            }
            wire.close();
        }
    }

    /**
     * Wait until the Session completion.
     * @throws InterruptedException if interrupted while waiting
     * NOTE: This method is provided for testing purposes only.
     */
    public void waitForCompletion() throws InterruptedException {
        if (!closeCleanUpRegistered.get()) {
            throw new IllegalStateException("Session close is not submitted");
        }
        completed.lock();
        try {
            while (!completed.get()) {
                completed.emptyCondition().await();
            }
        } finally {
            completed.unlock();
        }
    }

    /**
     * Wait until there are no more ServerResources in the Disposer to process.
     * It can be called even when the Session is not shutdown or closed. However, in that case,
     * there may be a possibility that a ServerResource to be processed is added to the Disposer later.
     * NOTE: This method is provided for testing purposes only and is intended to be used only in tests provided in tsubakuro.
     */
    public void waitForDisposerEmpty() {
        disposer.waitForEmpty();
    }

    @Override
    @Nonnull
    public Wire getWire() {
        if (wire == null) {
            throw new IllegalStateException("Session is not connected to the wire yet");
        }
        return wire;
    }

    @Override
    public void put(@Nonnull ServerResource resource) {
        services.put(resource);
    }

    @Override
    public void remove(@Nonnull ServerResource resource) {
        services.remove(resource);
    }

    /**
     * Returns the blobPathMapping.
     * Supposed to be used by SqlServiceStub
     * @return the blobPathMapping
     */
    public BlobPathMapping getBlobPathMapping() {
        return blobPathMapping;
    }

    static CoreServiceException newUnknown(@Nonnull CoreResponse.UnknownError message) {
        assert message != null;
        return new CoreServiceException(CoreServiceCode.UNKNOWN, message.getMessage());
    }

    static byte[] toDelimitedByteArray(Message request) throws IOException {
        try (var buffer = new ByteArrayOutputStream()) {
            request.writeDelimitedTo(buffer);
            return buffer.toByteArray();
        }
    }

    // for diagnostic
    static class ServiceInfoAction implements Consumer<ServerResource> {
        String diagnosticInfo = "";

        @Override
        public void accept(ServerResource r) {
            if (r instanceof SqlServiceStub) {
                diagnosticInfo += ((SqlServiceStub) r).diagnosticInfo();
            }
        }
        public String diagnosticInfo() {
            return diagnosticInfo;
        }
    }

    /**
     * Returns diagnostic information about this session.
     * @return the diagnostic information
     */
    public String diagnosticInfo() {
        if (closed.get() != SESSION_CLOSED) {
            String sessionId = "";
            if (wire instanceof WireImpl) {
                sessionId = Long.toString(((WireImpl) wire).sessionId());
            }
            String diagnosticInfo = "session " + sessionId + System.getProperty("line.separator");

            var serviceInfoAction = new ServiceInfoAction();
            services.forEach(serviceInfoAction);
            return diagnosticInfo + serviceInfoAction.diagnosticInfo() + wire.diagnosticInfo() + System.getProperty("line.separator");
        }
        return "";
    }
}
