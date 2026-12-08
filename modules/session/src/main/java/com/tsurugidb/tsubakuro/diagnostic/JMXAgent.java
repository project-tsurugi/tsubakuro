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
package com.tsurugidb.tsubakuro.diagnostic;

import java.lang.management.ManagementFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import javax.management.InstanceAlreadyExistsException;
import javax.management.MBeanRegistrationException;
import javax.management.MBeanServer;
import javax.management.MalformedObjectNameException;
import javax.management.NotCompliantMBeanException;
import javax.management.ObjectName;

import com.tsurugidb.tsubakuro.diagnostic.common.SessionInfo;

/**
 * JMX Agent for Tsubakuro.
 */
public final class JMXAgent {
    private static MBeanServer mbs;
    private static ObjectName name;
    private static AtomicReference<SessionInfo> mbean = new AtomicReference<>();

    private static AtomicBoolean creating = new AtomicBoolean();

    private static void setUp() {
        try {
            mbs = ManagementFactory.getPlatformMBeanServer();
            name = new ObjectName("com.tsurugidb.tsubakuro.diagnostic.common:type=SessionInfo");
            var mb = new SessionInfo();
            mbs.registerMBean(mb, name);
            mbean.set(mb);
        } catch (MalformedObjectNameException e) {
            e.printStackTrace();
        } catch (NotCompliantMBeanException e) {
            e.printStackTrace();
        } catch (MBeanRegistrationException e) {
            e.printStackTrace();
        } catch (InstanceAlreadyExistsException e) {
            e.printStackTrace();
        }
    }

    /**
     * Gets the SessionInfo MBean instance, initializing it if necessary.
     * @return the SessionInfo MBean instance
     */
    public static SessionInfo sessionInfo() {
        while (mbean.get() == null) {
            if (!creating.getAndSet(true)) {
                setUp();
            }
        }
        return mbean.get();
    }

    private JMXAgent() {
    }
}
