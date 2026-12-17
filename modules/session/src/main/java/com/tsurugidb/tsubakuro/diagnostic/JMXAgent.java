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
    // the MBean is created and registered when Holder is first used, which the JVM does only once (lazy holder idiom)
    private static final class Holder {
        static final SessionInfo MBEAN = setUp();

        private Holder() {
        }
    }

    private static SessionInfo setUp() {
        try {
            MBeanServer mbs = ManagementFactory.getPlatformMBeanServer();
            ObjectName name = new ObjectName("com.tsurugidb.tsubakuro.diagnostic.common:type=SessionInfo");
            var mbean = new SessionInfo();
            mbs.registerMBean(mbean, name);
            return mbean;
        } catch (MalformedObjectNameException e) {
            e.printStackTrace();
        } catch (NotCompliantMBeanException e) {
            e.printStackTrace();
        } catch (MBeanRegistrationException e) {
            e.printStackTrace();
        } catch (InstanceAlreadyExistsException e) {
            e.printStackTrace();
        }
        return null;
    }

    /**
     * Gets the SessionInfo MBean instance, initializing it if necessary.
     * @return the SessionInfo MBean instance, or null if it could not be registered
     */
    public static SessionInfo sessionInfo() {
        return Holder.MBEAN;
    }

    private JMXAgent() {
    }
}
