/*
 * Copyright 2019-2023 Project Tsurugi.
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

#include <jni.h>
#include "com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl.h"
#include "udf_wires.h"
#include "exception_utility.h"

using namespace tateyama::common::wire;

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl
 * Method:    getConnectorNative
 * Signature: (Ljava/lang/String;)J
 */
JNIEXPORT jlong JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl_getConnectorNative
(JNIEnv *env, jclass, jstring name)
{
    const char* name_ = env->GetStringUTFChars(name, NULL);
    try {
        connection_container* container;
        if (name_ == NULL) return 0;
        jsize len_ = env->GetStringUTFLength(name);

        container = new connection_container(std::string_view(name_, len_));
        env->ReleaseStringUTFChars(name, name_);
        return static_cast<jlong>(reinterpret_cast<std::uintptr_t>(container));
    } catch (std::exception &e) {
        env->ReleaseStringUTFChars(name, name_);
        exception_utility::throw_io_exception(env, e.what());
        return 0;
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl
 * Method:    requestNative
 * Signature: (J)J
 */
JNIEXPORT jlong JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl_requestNative
(JNIEnv *env, jclass, jlong handle)
{
    try {
        connection_container* container = reinterpret_cast<connection_container*>(static_cast<std::uintptr_t>(handle));
        return container->get_connection_queue().request();
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
        return 0;
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl
 * Method:    waitNative
 * Signature: (JJ)J
 */
JNIEXPORT jlong JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl_waitNative__JJ
(JNIEnv *env, jclass, jlong handle, jlong id)
{
    try {
        connection_container* container = reinterpret_cast<connection_container*>(static_cast<std::uintptr_t>(handle));
        if (auto session_id = container->get_connection_queue().wait(id); session_id != tateyama::common::wire::connection_queue::session_id_indicating_error) {
            return session_id;
        }
        exception_utility::throw_exception(env, "Ljava/net/ConnectException;", "IPC connection establishment failure");
        return 0;
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
        return 0;
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl
 * Method:    waitNative
 * Signature: (JJJ)J
 */
JNIEXPORT jlong JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl_waitNative__JJJ
(JNIEnv *env, jclass, jlong handle, jlong id, long timeout)
{
    try {
        connection_container* container = reinterpret_cast<connection_container*>(static_cast<std::uintptr_t>(handle));
        if (auto session_id = container->get_connection_queue().wait(id, timeout / 1000); session_id != tateyama::common::wire::connection_queue::session_id_indicating_error) {
            return session_id;
        }
        exception_utility::throw_exception(env, "Ljava/net/ConnectException;", "IPC connection establishment failure");
        return 0;
    } catch (std::exception &e) {
        exception_utility::throw_exception(env, "Ljava/util/concurrent/TimeoutException;", e.what());
        return 0;
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl
 * Method:    checkNative
 * Signature: (JJ)Z
 */
JNIEXPORT jboolean JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl_checkNative
(JNIEnv *env, jclass, jlong handle, jlong id)
{
    try {
        connection_container* container = reinterpret_cast<connection_container*>(static_cast<std::uintptr_t>(handle));
        return container->get_connection_queue().check(id);
    } catch (std::exception &e) {
        exception_utility::throw_exception(env, "Ljava/util/concurrent/TimeoutException;", e.what());
        return false;
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl
 * Method:    closeConnectorNative
 * Signature: (J)V
 */
JNIEXPORT void JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_connection_IpcConnectorImpl_closeConnectorNative
(JNIEnv *env, jclass, jlong handle)
{
    try {
        connection_container* container = reinterpret_cast<connection_container*>(static_cast<std::uintptr_t>(handle));
        delete container;
    } catch (std::exception &e) {
        exception_utility::throw_exception(env, "Ljava/util/concurrent/TimeoutException;", e.what());
    }
}
