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

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nonnull;

import com.tsurugidb.diagnostics.proto.Diagnostics;
import com.tsurugidb.framework.proto.FrameworkResponse;
import com.tsurugidb.sql.proto.SqlResponse;
import com.tsurugidb.tsubakuro.channel.common.connection.sql.ResultSetWire;
import com.tsurugidb.tsubakuro.channel.common.connection.wire.Response;
import com.tsurugidb.tsubakuro.common.BlobPathMapping;
import com.tsurugidb.tsubakuro.exception.CoreServiceCode;
import com.tsurugidb.tsubakuro.exception.CoreServiceException;
import com.tsurugidb.tsubakuro.exception.ResponseTimeoutException;
import com.tsurugidb.tsubakuro.exception.ServerException;
import com.tsurugidb.tsubakuro.util.ByteBufferInputStream;
import com.tsurugidb.tsubakuro.util.Pair;

/**
 * A simple implementation of {@link Response} which just returns payload data.
 */
public class ChannelResponse implements Response {
    static final Logger LOG = LoggerFactory.getLogger(ChannelResponse.class);

    /**
     * subchannel id of metadata channel
     */
    public static final String METADATA_CHANNEL_ID = "metadata";

    /**
     * subchannel id of relation channel
     */
    public static final String RELATION_CHANNEL_ID = "relation";

    /**
     * cancelStatus >= 0 indicates the slot number in the responseBox and means the request has been sent to the server
     *  transition to CANCEL_STATUS_RESPONSE_ARRIVED by responseArrive
     *  transition to CANCEL_STATUS_CANCEL_SENDING by cancel and then CANCEL_STATUS_CANCEL_SENT
     * cancelStatus < 0 indicates various states before or during sending the request or cancel request
     */
    private final AtomicInteger cancelStatus = new AtomicInteger();

    /**
     * the request is in the queue (initial state case 1)
     *  transition to CANCEL_STATUS_REQUEST_SENDING by canAssignSlot returning true
     *  transition to CANCEL_STATUS_CANCEL_BEFORE_REQUEST_SEND by cancel
    */
    public static final int CANCEL_STATUS_NO_SLOT = -1;

    /**
     * the request is to be sent (initial state case 2 and is an intermediate state).
     *   transition to slot (>= 0) by finishAssignSlot
     *   transition to CANCEL_STATUS_ALREADY_RECEIVED by responseArrive (may occur due to race condition)
     *   transition to CANCEL_STATUS_REQUEST_DO_NOT_SEND by responseArrive (IOException arose in request send)
     *   do nothing in cancel and try again
     */
    public static final int CANCEL_STATUS_REQUEST_SENDING = -5;

    /**
     * the response for the request has arrived (final state)
     *  do nothing by cancel
     *  do nothing by responseArrive if IOException arose in request send, else AssertionError
     */
    public static final int CANCEL_STATUS_RESPONSE_ARRIVED = -2;

    /**
     * the request is not sent out due to IOException arose in request send (final state)
     *   do nothing by finishAssignSlot
     *   do nothing by responseArrive if IOException arose in request send, else AssertionError
     *   do nothing by cancel
     */
    public static final int CANCEL_STATUS_REQUEST_DO_NOT_SEND = -6;

    /**
     * the response for the cancel request is already received (intermediate state)
     *  transition to CANCEL_STATUS_RESPONSE_ARRIVED by finishAssignSlot
     *  do nothing in cancel and try again
     */
    public static final int CANCEL_STATUS_ALREADY_RECEIVED = -8;

    /**
     * cancel request is being sent (intermediate state)
     *  transition to CANCEL_STATUS_CANCEL_SENT immediately after send cancel request to the server
     *  do nothing in responseArrive and try again
     *  do nothing in cancel and try again
     */
    public static final int CANCEL_STATUS_CANCEL_SENDING = -3;

    /**
     * cancel request has been sent out
     *  transition to CANCEL_STATUS_RESPONSE_ARRIVED by responseArrive
     *  do nothing by canAssignSlot and returns false
     *  do nothing by cancel
     */
    public static final int CANCEL_STATUS_CANCEL_SENT = -4;

    /**
     * the request is canceled before sending (final state)
     *  do nothing by canAssignSlot and returns false
     *  do nothing by cancel (indicates cancel twice)
     */
    public static final int CANCEL_STATUS_CANCEL_BEFORE_REQUEST_SEND = -9;

    private final AtomicLong cancelThreadId = new AtomicLong(0L);

    private final AtomicReference<ByteBuffer> main = new AtomicReference<>();
    private final AtomicReference<SqlResponse.ExecuteQuery> metadata = new AtomicReference<>();
    private final AtomicReference<ResultSetWire> resultSetWire = new AtomicReference<>();
    private final AtomicReference<Exception> exceptionMain = new AtomicReference<>();
    private final AtomicReference<Exception> exceptionResultSet = new AtomicReference<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean canceled = new AtomicBoolean();
    private final Link link;
    private String resultSetName = ""; // for diagnostic
    private final ConcurrentHashMap<String, Pair<String, Boolean>> blobs = new ConcurrentHashMap<>();
    private BlobPathMapping blobPathMapping = null;
    /**
     * An exception notifying that the request has been canceled.
     */
    public static class AlreadyCanceledException extends IOException {
        AlreadyCanceledException() {
        }
    }

    /**
     * A file input stream class with file path return functionality.
     */
    public static class FileInputStreamWithPath extends FileInputStream {
        private final Path path;

        /**
         * Creates a new instance
         * @param path the file path
         * @throws IOException the file indicated by path does not exist
         */
        FileInputStreamWithPath(Path path) throws IOException {
            super(path.toString());
            this.path = path;
        }

        /**
         * Returns a Path of the file corresponding to the FileInputStream.
         * @return a Path of the file
         */
        public Path path() {
            return path;
        }
    }

    /**
     * Creates a new instance
     *
     * @param link the link object by which this ChannelResponse pulls a message from the SQL server
     * @param slot the slot number in the responseBox
     */
    public ChannelResponse(Link link, int slot) {
        this.link = link;
        this.cancelStatus.set(CANCEL_STATUS_REQUEST_SENDING);
    }

    /**
     * Creates a new instance that is not associated with a slot in the responseBox
     *
     * @param link the link object by which this ChannelResponse pulls a message from the SQL server
     */
    public ChannelResponse(Link link) {
        this.link = link;
        this.cancelStatus.set(CANCEL_STATUS_NO_SLOT);
    }

    @Override
    public boolean isMainResponseReady() {
        return (main.get() != null) || (exceptionMain.get() != null);
    }

    @Override
    public ByteBuffer waitForMainResponse() throws IOException, ServerException {
        try {
            return waitForMainResponse(0, null);
        } catch (TimeoutException e) { // TimeoutException won't be occur when timeout is 0.
            throw new ResponseTimeoutException(e.getMessage(), e);
        }
    }

    @Override
    public ByteBuffer waitForMainResponse(long timeout, TimeUnit unit) throws IOException, ServerException, TimeoutException {
        while (true) {
            var n = link.messageNumber();
            if (main.get() != null) {
                return main.get();
            }
            var ex = exceptionMain.getAndSet(null);
            if (ex != null) {
                if (canceled.get() && ex instanceof CoreServiceException) {
                    if (((CoreServiceException) ex).getDiagnosticCode() == CoreServiceCode.OPERATION_CANCELED) {
                        throw new AlreadyCanceledException();
                    }
                }
                wrapAndThrow(ex);
                throw new IOException(ex.getMessage(), ex);
            }
            try {
                link.pullMessage(n, timeout, unit);
            } catch (IOException | TimeoutException e) {
                // serious error, cannot pull message
                wrapAndThrow(e);
                throw new IOException(e.getMessage(), e);
            }
        }
    }

    void wrapAndThrow(Exception e) throws IOException, ServerException {
        if (e instanceof CoreServiceException) {
            throw ((CoreServiceException) e).newException();
        }
        if (e instanceof ResponseTimeoutException) {
            throw (ResponseTimeoutException) e;
        }
        if (e instanceof TimeoutException) {
            throw new ResponseTimeoutException(e.getMessage(), e);
        }
    }

    @Override
    public InputStream openSubResponse(String id) throws NoSuchElementException, IOException, InterruptedException, ServerException {
        if (id.equals(METADATA_CHANNEL_ID)) {
            waitForResultSetOrMainResponse();
            return metadataChannel();
        } else if (id.equals(RELATION_CHANNEL_ID)) {
            waitForResultSetOrMainResponse();
            return relationChannel();
        } else {
            waitForMainResponse();
            return returnsBlob(id);
        }
    }

    @Override
    public InputStream openSubResponse(String id, long timeout, TimeUnit unit) throws NoSuchElementException, IOException, InterruptedException, ServerException, TimeoutException {
        if (timeout == 0 || unit == null) {
            return openSubResponse(id);
        }
        if (id.equals(METADATA_CHANNEL_ID)) {
            waitForResultSetOrMainResponse(timeout, unit);
            return metadataChannel();
        } else if (id.equals(RELATION_CHANNEL_ID)) {
            waitForResultSetOrMainResponse(timeout, unit);
            return relationChannel();
        } else {
            waitForMainResponse(timeout, unit);
            return returnsBlob(id);
        }
    }

    private InputStream returnsBlob(String id) throws NoSuchElementException, IOException {
        Pair<String, Boolean> entry = blobs.get(id);
        if (entry != null) {
            String sfn = entry.getLeft();
            if (sfn != null) {
                String serverFileName = sfn.startsWith("/") ? sfn : "/" + sfn;
                String[] serverFileNameElements = serverFileName.split("/");
                if (blobPathMapping != null) {
                    Path filePath  = null;
                    outerloop: for (var m : blobPathMapping.getOnReceive()) {
                        String msp = m.getServerPath();
                        String serverPath = msp.startsWith("/") ? msp : "/" + msp;
                        String[] serverPathElements = serverPath.split("/");
                        int length = serverPathElements.length;
                        if (serverFileNameElements.length < serverPathElements.length) {
                            continue;
                        }
                        for (int i = 0; i < length; i++) {
                            if (!serverFileNameElements[i].equals(serverPathElements[i])) {
                                continue outerloop;
                            }
                        }
                        filePath = m.getClientPath();
                        for (int i = length; i < serverFileNameElements.length; i++) {
                            filePath = filePath.resolve(serverFileNameElements[i]);
                        }
                        return getFileInputStream(filePath);
                    }
                }
                return getFileInputStream(Paths.get(serverFileName));
            }
        }
        throw new NoSuchElementException("client failed to receive BLOB file in privileged mode: {illegal SubResponse id: " + id + "}");
    }

    private FileInputStream getFileInputStream(Path serverFile) throws IOException {
        if (Files.notExists(serverFile)) {
            throw new NoSuchFileException("client failed to receive BLOB file in privileged mode: {NoSuchFile:" + serverFile + "}");
        }
        if (!Files.isReadable(serverFile)) {
            throw new AccessDeniedException("client failed to receive BLOB file in privileged mode: {CannotRead: " + serverFile + "}");
        }
        return new FileInputStreamWithPath(serverFile);
    }

    @Override
    public void close() throws IOException, InterruptedException {
        closed.set(true);
    }

    /**
     * Check if the request is ready to be sent.
     *
     * @param slot the slot number in the responseBox
     * @return true when slot is assigned, false when slot is already assigned or cancel has already took place
     */
    boolean canAssignSlot() {
        while (true) {
            var expected = cancelStatus.get();
            if (expected == CANCEL_STATUS_NO_SLOT) {
                if (cancelStatus.compareAndSet(expected, CANCEL_STATUS_REQUEST_SENDING)) {
                    return true;
                }
                continue;
            }
            if (expected == CANCEL_STATUS_CANCEL_BEFORE_REQUEST_SEND) {
                return false;
            }
            if (expected == CANCEL_STATUS_CANCEL_SENT) {
                return false;
            }
            LOG.error("canAssignSlot: cancelStatus = " + expected);
            return false;
        }
    }

    /**
     * set cancelStatus and slot to the slot number given.
     * This method is called after the request has been sent to the server,
     * which may arise some race condition on cancelStatus.
     *
     * @param slot the slot number in the responseBox
     */
    void finishAssignSlot(int slot) {
        while (true) {
            var expected = cancelStatus.get();
            if (expected == CANCEL_STATUS_ALREADY_RECEIVED) {  // in case of race condition
                if (cancelStatus.compareAndSet(expected, CANCEL_STATUS_RESPONSE_ARRIVED)) {
                    return;
                }
                continue;
            }
            if (expected == CANCEL_STATUS_REQUEST_SENDING) {
                if (cancelStatus.compareAndSet(expected, slot)) {
                    return;
                }
                continue;
            }
            if (expected == CANCEL_STATUS_REQUEST_DO_NOT_SEND) {
                return;
            }
            throw new AssertionError("finishAssignSlot: illegal cancelStatus = " + expected);
        }
    }

    @Override
    public void cancel() throws IOException {
        canceled.set(true);
        while (true) {
            var expected = cancelStatus.get();
            if (expected >= 0) {
                if (cancelStatus.compareAndSet(expected, CANCEL_STATUS_CANCEL_SENDING)) {
                    try {
                        cancelThreadId.set(Thread.currentThread().getId());
                        link.sendInternal(expected, CancelMessage.header(link.sessionId), CancelMessage.payload(), this);
                    } finally {
                        cancelThreadId.set(0);
                        cancelStatus.set(CANCEL_STATUS_CANCEL_SENT);
                    }
                    return;
                }
                continue;
            }
            if (expected == CANCEL_STATUS_NO_SLOT) {
                if (cancelStatus.compareAndSet(expected, CANCEL_STATUS_CANCEL_BEFORE_REQUEST_SEND)) {
                    exceptionMain.set(new CoreServiceException(CoreServiceCode.valueOf(Diagnostics.Code.OPERATION_CANCELED), "The operation was canceled before the request was sent to the server"));
                    return; // cancel before request send
                }
                continue;
            }
            if (expected == CANCEL_STATUS_RESPONSE_ARRIVED || expected == CANCEL_STATUS_REQUEST_DO_NOT_SEND) {
                return; // response has already arrived or request was not sent
            }
            if (expected == CANCEL_STATUS_CANCEL_SENT || expected == CANCEL_STATUS_CANCEL_BEFORE_REQUEST_SEND) {
                return; // cancel twice
            }
            if (expected == CANCEL_STATUS_REQUEST_SENDING || expected == CANCEL_STATUS_ALREADY_RECEIVED || expected == CANCEL_STATUS_CANCEL_SENDING) {
                continue; // they are intermediate states, try again
            }
            throw new AssertionError("cancel: illegal cancelStatus = " + expected);
        }
    }

    /**
     * Sets the exception indicating that the operation was canceled before sending the request to the server.
     */
    public void cancelSuccessWithoutServerInteraction() {
        exceptionMain.set(new CoreServiceException(CoreServiceCode.valueOf(Diagnostics.Code.OPERATION_CANCELED), "The operation was canceled before the request was sent to the server"));
    }

    /**
     * Sets a path mapping used in receiving BLOBs.
     * @param mapping the target server path to be transformed, must be a directory
     */
    public void setBlobPathMapping(BlobPathMapping mapping) {
        blobPathMapping = mapping;
    }

    private void responseArrive(boolean received) {
        if (cancelThreadId.longValue() == Thread.currentThread().getId()) {
            return;
        }
        while (true) {
            var expected = cancelStatus.get();
            if (expected >= 0) {
                if (cancelStatus.compareAndSet(expected, CANCEL_STATUS_RESPONSE_ARRIVED)) {
                    return;
                }
                continue;
            }
            switch (expected) {
                case CANCEL_STATUS_REQUEST_SENDING:
                    if (!received) {
                        if (cancelStatus.compareAndSet(expected, CANCEL_STATUS_REQUEST_DO_NOT_SEND)) {
                            return;
                        }
                        break;
                    }
                    if (cancelStatus.compareAndSet(expected, CANCEL_STATUS_ALREADY_RECEIVED)) {  // race condition
                        return;
                    }
                    break;
                case CANCEL_STATUS_REQUEST_DO_NOT_SEND:
                case CANCEL_STATUS_NO_SLOT:
                    if (!received) {
                        return;
                    }
                    throw new AssertionError("response returned even though the request was not sent, state: " + expected);
                case CANCEL_STATUS_CANCEL_SENDING:
                    continue;  // try again if status is CANCEL_STATUS_CANCEL_SENDING.
                case CANCEL_STATUS_CANCEL_SENT:
                    if (cancelStatus.compareAndSet(expected, CANCEL_STATUS_RESPONSE_ARRIVED)) {
                        return; // Cancel operation is being executed at the same time. Either, REQUESTED or RESPONSE_ARRIVED, is OK.
                    }
                    break;
                case CANCEL_STATUS_RESPONSE_ARRIVED:
                    if (!received) {
                        return;
                    }
                    throw new AssertionError("response arrived twice, implies some error");
                default:
                    throw new AssertionError("illegal CANCEL_STATUS: " + expected);
            }
        }
    }

    private InputStream relationChannel() throws IOException, InterruptedException, ServerException {
        if (resultSetWire.get() != null) {
            return resultSetWire.get().getByteBufferBackedInput();
        }
        var e = exceptionResultSet.get();
        if (e != null) {
            wrapAndThrow(e);
            throw new IOException(e.getMessage(), e);
        }
        return new ByteArrayInputStream(new byte[0]);
    }

    private InputStream metadataChannel() throws IOException, InterruptedException, ServerException {
        if (metadata.get() != null) {
            var recordMeta = metadata.get().getRecordMeta();
            return new ByteBufferInputStream(ByteBuffer.wrap(recordMeta.toByteArray()));
        }
        var e = exceptionResultSet.get();
        if (e != null) {
            wrapAndThrow(e);
            throw new IOException(e.getMessage(), e);
        }
        return new ByteArrayInputStream(new byte[0]);
    }

    private void waitForResultSetOrMainResponse() throws IOException, InterruptedException {
        try {
            waitForResultSetOrMainResponse(0, null);
        } catch (TimeoutException e) { // TimeoutException won't be occur when timeout is 0.
            throw new ResponseTimeoutException(e.getMessage(), e);
        }
    }

    private void waitForResultSetOrMainResponse(long timeout, TimeUnit unit) throws IOException, InterruptedException, TimeoutException {
        while (true) {
            var n = link.messageNumber();
            if (isResultSetReady() || (isMainResponseReady())) {
                return;
            }
            link.pullMessage(n, timeout, unit);
        }
    }

    private boolean isResultSetReady() {
        return (resultSetWire.get() != null) || (exceptionResultSet.get() != null);
    }

    // get call from a thread that has received the response
    void setMainResponse(@Nonnull ByteBuffer response) {
        Objects.requireNonNull(response);
        responseArrive(true);
        try {
            main.set(skipFrameworkHeader(response));
        } catch (IOException | CoreServiceException e) {
            exceptionMain.set(e);
        }
    }

    /**
     * Sets an exception occurred during receiving the main response.
     * @param exception the exception occurred
     */
    public void setMainResponse(@Nonnull IOException exception) {
        Objects.requireNonNull(exception);
        var e = exceptionMain.getAndSet(null);
        if (e != null) {
            e.addSuppressed(exception);
            exceptionMain.set(e);
            return;
        }
        responseArrive(false);
        exceptionMain.set(exception);
    }

    /**
     * Sets the ResultSetWire associated with this ChannelResponse.
     * @param response the response ByteBuffer
     * @param rsw the ResultSetWire to be associated
     */
    public void setResultSet(@Nonnull ByteBuffer response, @Nonnull ResultSetWire rsw) {
        Objects.requireNonNull(response);
        Objects.requireNonNull(rsw);
        try {
            var sqlResponse = SqlResponse.Response.parseDelimitedFrom(new ByteBufferInputStream(skipFrameworkHeader(response)));
            var detailResponse = sqlResponse.getExecuteQuery();
            resultSetName = detailResponse.getName();
            rsw.connect(resultSetName);

            metadata.set(detailResponse);
            resultSetWire.set(rsw);
        } catch (IOException | CoreServiceException e) {
            exceptionResultSet.set(e);
        }
    }

    private ByteBuffer skipFrameworkHeader(ByteBuffer response) throws IOException, CoreServiceException {
        response.rewind();
        var header = FrameworkResponse.Header.parseDelimitedFrom(new ByteBufferInputStream(response));
        if (header.getPayloadType() == com.tsurugidb.framework.proto.FrameworkResponse.Header.PayloadType.SERVER_DIAGNOSTICS) {
            var errorResponse = com.tsurugidb.diagnostics.proto.Diagnostics.Record.parseDelimitedFrom(new ByteBufferInputStream(response));
            throw new CoreServiceException(CoreServiceCode.valueOf(errorResponse.getCode()), errorResponse.getMessage());
        }
        if (header.hasBlobs()) {
            for (var e : header.getBlobs().getBlobsList()) {
                blobs.put(e.getChannelName(), Pair.of(e.getPath(), e.getTemporary()));
            }
        }
        return response;
    }

    /**
     * Returns the name of the ResultSetWire associated with this ChannelResponse, exists for diagnostic.
     * @return result set name
     */
    public String resultSetName() {
        return resultSetName;
    }

    /**
     * Returns diagnostic information about this ChannelResponse.
     * @return diagnostic information string
     */
    public String diagnosticInfo() {
        String diagnosticInfo = " response status: ";
        if (!resultSetName.isEmpty()) {
            diagnosticInfo += "resultSetWire connected, Name = ";
            diagnosticInfo += resultSetName;
        } else {
            diagnosticInfo += "waiting for some response message";
        }
        return diagnosticInfo;
    }
}
