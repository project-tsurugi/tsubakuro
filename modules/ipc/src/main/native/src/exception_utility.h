/*
 * Copyright 2019-2026 Project Tsurugi.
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
#pragma once

#include <jni.h>

#include <exception>
#include <string>

namespace tateyama::common::wire {

class exception_utility {
public:
    static void throw_io_exception(JNIEnv *env, const std::string& message) {
        jclass classj = env->FindClass("Ljava/io/IOException;");
        if (classj == nullptr) { std::abort(); }
        env->ThrowNew(classj, message.c_str());
        env->DeleteLocalRef(classj);
    }
    static void throw_exception(JNIEnv *env, const std::string& type, const std::string& message) {
        jclass classj = env->FindClass(type.c_str());
        if (classj == nullptr) { std::abort(); }
        env->ThrowNew(classj, message.c_str());
        env->DeleteLocalRef(classj);
    }
};

};  // namespace tateyama::common::wire
