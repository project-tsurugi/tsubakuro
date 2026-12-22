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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

class QueuesTest {

    private static final byte[] HEADER = new byte[0];

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * When a slot is returned, the requests canceled before being sent are skipped,
     * and the next request is sent (tsurugi-issues#1720).
     */
    @Test
    void returnSlot_skips_canceled_requests() throws Exception {
        var link = new RecordingLink();
        int size = Link.responseBoxSize();
        for (int i = 0; i < size; i++) {
            link.send(HEADER, bytes("occupy" + i));  // fill all slots
        }
        assertEquals(size, link.sent().size());

        // more requests than the slots are queued, and canceled before being sent
        for (int i = 0; i < size + 1; i++) {
            link.send(HEADER, bytes("canceled" + i)).cancel();
        }
        var last = link.send(HEADER, bytes("last"));
        assertEquals(size, link.sent().size());  // nothing has been sent since

        link.receive(0, bytes("response"));  // returns slot 0

        var sent = link.sent();
        assertEquals(size + 1, sent.size());
        assertEquals(0, sent.get(size).slot());
        assertArrayEquals(bytes("last"), sent.get(size).payload());

        link.receive(0, bytes("response to last"));
        var main = last.waitForMainResponse();
        var body = new byte[main.remaining()];
        main.get(body);
        assertArrayEquals(bytes("response to last"), body);
    }

    @Test
    void returnSlot_sends_one_request() throws Exception {
        var link = new RecordingLink();
        int size = Link.responseBoxSize();
        for (int i = 0; i < size; i++) {
            link.send(HEADER, bytes("occupy" + i));
        }
        link.send(HEADER, bytes("queued0"));
        link.send(HEADER, bytes("queued1"));

        link.receive(5, bytes("response"));  // returns slot 5

        var sent = link.sent();
        assertEquals(size + 1, sent.size());  // only one slot is free
        assertEquals(5, sent.get(size).slot());
        assertArrayEquals(bytes("queued0"), sent.get(size).payload());
    }
}
