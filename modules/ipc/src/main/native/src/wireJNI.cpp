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
#include <stdint.h>
#include "com_tsurugidb_tsubakuro_channel_ipc_IpcLink.h"
#include "com_tsurugidb_tsubakuro_channel_ipc_sql_ResultSetWireImpl.h"
#include "udf_wires.h"
#include "exception_utility.h"

using namespace tateyama::common::wire;

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_IpcLink
 * Method:    openNative
 * Signature: (Ljava/lang/String;)J
 */
JNIEXPORT jlong JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_IpcLink_openNative
(JNIEnv *env, jclass, jstring name)
{
    const char* name_ = env->GetStringUTFChars(name, nullptr);
    try {
        session_wire_container* swc;
        if (name_ == nullptr) return 0;
        jsize len_ = env->GetStringUTFLength(name);

        swc = new session_wire_container(std::string_view(name_, len_));
        env->ReleaseStringUTFChars(name, name_);
        return static_cast<jlong>(reinterpret_cast<std::uintptr_t>(swc));
    } catch (std::exception &e) {
        env->ReleaseStringUTFChars(name, name_);
        exception_utility::throw_io_exception(env, e.what());
        return 0;
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_IpcLink
 * Method:    sendNative
 * Signature: (JI[B)V
 */
JNIEXPORT void JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_IpcLink_sendNative
  (JNIEnv *env, jclass, jlong handle, jint slot, jbyteArray message) {
    try {
        session_wire_container* swc = reinterpret_cast<session_wire_container*>(static_cast<std::uintptr_t>(handle));

        auto m_address = env->GetByteArrayElements(message, nullptr);

        auto& request_wire = swc->get_request_wire();
        request_wire.write(static_cast<signed char*>(m_address), env->GetArrayLength(message), slot);
        env->ReleaseByteArrayElements(message, m_address, JNI_ABORT);
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_IpcLink
 * Method:    awaitNative
 * Signature: (JJ)I
 */
JNIEXPORT jint JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_IpcLink_awaitNative
  (JNIEnv *env, jclass, jlong handle, jlong timeout) {
    session_wire_container* swc = reinterpret_cast<session_wire_container*>(static_cast<std::uintptr_t>(handle));
    auto& response_wire = swc->get_response_wire();

    jlong timeout_remain = (timeout > 0) ? timeout : INT64_MAX;  // in microseconds.
    while (true) {
        try {
            auto watch_interval = static_cast<jlong>(unidirectional_response_wire::watch_interval * 1000000);
            jlong timeout_this_time = (timeout_remain > watch_interval) ? watch_interval : timeout_remain;
            timeout_remain -= timeout_this_time;
            auto header = response_wire.await(timeout_this_time);
            if (header.get_type() != 0) {
                return header.get_idx();
            }
            return -1;
        } catch (std::exception &e) {
            if (timeout_remain == 0) {
                exception_utility::throw_exception(env, "Ljava/util/concurrent/TimeoutException;", e.what());
                return 0;
            }
            if (response_wire.check_shutdown()) {
                exception_utility::throw_io_exception(env, "Session has been shutdown");
                return 0;
            }
            if (auto err = swc->get_status_provider().is_alive(); !err.empty()) {
                exception_utility::throw_io_exception(env, std::string("No response from the server for a long time, server status check result is '") + err + "'");
                return 0;
            }
        }
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_IpcLink
 * Method:    getInfoNative
 * Signature: (J)I
 */
JNIEXPORT jint JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_IpcLink_getInfoNative
  (JNIEnv *env, jclass, jlong handle)
{
    try {
        session_wire_container* swc = reinterpret_cast<session_wire_container*>(static_cast<std::uintptr_t>(handle));

        return swc->get_response_wire().get_type();
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
        return 0;
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_IpcLink
 * Method:    receiveNative
 * Signature: (J)[B
 */
JNIEXPORT jbyteArray JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_IpcLink_receiveNative
  (JNIEnv *env, jclass, jlong handle)
{
    try {
        session_wire_container* swc = reinterpret_cast<session_wire_container*>(static_cast<std::uintptr_t>(handle));
        auto& response_wire = swc->get_response_wire();

        auto len = response_wire.get_length();
        jbyteArray dstj = env->NewByteArray(static_cast<jint>(len));
        if (dstj == NULL) {
            return NULL;
        }
        jbyte* dst = env->GetByteArrayElements(dstj, NULL);
        if (dst == NULL) {
            return NULL;
        }
        response_wire.read(dst);
        env->ReleaseByteArrayElements(dstj, dst, 0);

        return dstj;
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
        return nullptr;
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_IpcLink
 * Method:    isAliveNative
 * Signature: (J)Z
 */
JNIEXPORT jboolean JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_IpcLink_isAliveNative
(JNIEnv *env, jclass, jlong handle)
{
    try {
        session_wire_container* swc = reinterpret_cast<session_wire_container*>(static_cast<std::uintptr_t>(handle));
        if (swc->get_response_wire().check_shutdown()) {
            return false;
        }
        return swc->get_status_provider().is_alive().empty();
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
        return false;
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_IpcLink
 * Method:    isShutdownNative
 * Signature: (J)Z
 */
JNIEXPORT jboolean JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_IpcLink_isShutdownNative
(JNIEnv *env, jclass, jlong handle)
{
    try {
        session_wire_container* swc = reinterpret_cast<session_wire_container*>(static_cast<std::uintptr_t>(handle));
        return swc->get_response_wire().check_shutdown();
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
        return false;
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_IpcLink
 * Method:    closeNative
 * Signature: (J)V
 */
JNIEXPORT void JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_IpcLink_closeNative
(JNIEnv *env, jclass, jlong handle)
{
    try {
        session_wire_container* swc = reinterpret_cast<session_wire_container*>(static_cast<std::uintptr_t>(handle));

        if (swc != nullptr) {
            swc->get_response_wire().close();
        }
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_IpcLink
 * Method:    destroyNative
 * Signature: (J)V
 */
JNIEXPORT void JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_IpcLink_destroyNative
(JNIEnv *env, jclass, jlong handle)
{
    try {
        session_wire_container* swc = reinterpret_cast<session_wire_container*>(static_cast<std::uintptr_t>(handle));

        if (swc != nullptr) {
            if (swc->is_deletable()) {
                swc->get_request_wire().disconnect();
                delete swc;
            }
        }
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_sql_ResultSetWireImpl
 * Method:    createNative
 * Signature: (JLjava/lang/String;)J
 */
JNIEXPORT jlong JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_sql_ResultSetWireImpl_createNative
(JNIEnv *env, jclass, jlong handle, jstring name)
{
    try {
        session_wire_container* swc = reinterpret_cast<session_wire_container*>(static_cast<std::uintptr_t>(handle));

        session_wire_container::resultset_wires_container* rwc {};
        rwc = swc->create_resultset_wire();

        const char* name_ = env->GetStringUTFChars(name, nullptr);
        if (name_ == nullptr) {
            exception_utility::throw_io_exception(env, "name is null");
            return 0;
        }
        jsize len_ = env->GetStringUTFLength(name);

        try {
            rwc->connect(std::string_view(name_, len_));
            env->ReleaseStringUTFChars(name, name_);
        } catch (std::exception &e) {
            env->ReleaseStringUTFChars(name, name_);
            exception_utility::throw_io_exception(env, e.what());
            return 0;
        }

        return static_cast<jlong>(reinterpret_cast<std::uintptr_t>(rwc));
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
        return 0;
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_sql_ResultSetWireImpl
 * Method:    getChunkNative
 * Signature: (JJ)Ljava/nio/ByteBuffer;
 */
JNIEXPORT jobject JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_sql_ResultSetWireImpl_getChunkNative
  (JNIEnv *env, jclass, jlong handle, jlong timeout_ns)
{
    session_wire_container::resultset_wires_container* rwc = reinterpret_cast<session_wire_container::resultset_wires_container*>(static_cast<std::uintptr_t>(handle));
    bool do_timeout = (timeout_ns > 0);
    long timeout_us = do_timeout ? ((timeout_ns - 500) / 1000) + 1 : 0;
    long each_timeout = unidirectional_simple_wires::watch_interval * 1000000;
    if (each_timeout > timeout_us && timeout_us > 0) {
        each_timeout = timeout_us;
    }
    long current_timeout{};

    while (true) {
        try {
            current_timeout = (timeout_us > 0) ? std::min(each_timeout, timeout_us) : each_timeout;
            auto buf = rwc->get_chunk(current_timeout);
            if(buf.data()) {
                return env->NewDirectByteBuffer(static_cast<void*>(const_cast<char*>(buf.data())), buf.length());
            }
            return nullptr;
        } catch (std::exception &e) {
            if (do_timeout) {
                timeout_us -= current_timeout;
                if (timeout_us <= 0) {
                    exception_utility::throw_exception(env, "Ljava/io/InterruptedIOException;", std::string("No response from the server in the specified time (") + std::to_string(timeout_ns) + " nS)");
                    return nullptr;
                }
            }
            if (auto err = rwc->get_envelope()->get_status_provider().is_alive(); !err.empty()) {
                exception_utility::throw_io_exception(env, std::string("No response from the server for a long time, server status check result is '") + err + "'");
                return nullptr;
            }
            continue;
        }
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_sql_ResultSetWireImpl
 * Method:    disposeUsedDataNative
 * Signature: (JJ)V
 */
JNIEXPORT void JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_sql_ResultSetWireImpl_disposeUsedDataNative
(JNIEnv *env, jclass, jlong handle, jlong size)
{
    try {
        session_wire_container::resultset_wires_container* rwc = reinterpret_cast<session_wire_container::resultset_wires_container*>(static_cast<std::uintptr_t>(handle));

        if (size > 0) {
            rwc->dispose();
        }
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_sql_ResultSetWireImpl
 * Method:    isEndOfRecordNative
 * Signature: (J)Z
 */
JNIEXPORT jboolean JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_sql_ResultSetWireImpl_isEndOfRecordNative
(JNIEnv *env, jclass, jlong handle)
{
    try {
        session_wire_container::resultset_wires_container* rwc = reinterpret_cast<session_wire_container::resultset_wires_container*>(static_cast<std::uintptr_t>(handle));

        return static_cast<jboolean>(rwc->is_eor());
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
        return false;
    }
}

/*
 * Class:     com_tsurugidb_tsubakuro_channel_ipc_sql_ResultSetWireImpl
 * Method:    closeNative
 * Signature: (J)V
 */
JNIEXPORT void JNICALL Java_com_tsurugidb_tsubakuro_channel_ipc_sql_ResultSetWireImpl_closeNative
(JNIEnv *env, jclass, jlong handle)
{
    try {
        session_wire_container::resultset_wires_container* rwc = reinterpret_cast<session_wire_container::resultset_wires_container*>(static_cast<std::uintptr_t>(handle));

        if (rwc != nullptr) {
            session_wire_container* swc = rwc->get_envelope();
            if (swc != nullptr) {
                if (swc->dispose_resultset_wire(rwc)) {
                    swc->get_request_wire().disconnect();
                    delete swc;
                }
            }
        }
    } catch (std::exception &e) {
        exception_utility::throw_io_exception(env, e.what());
    }
}
