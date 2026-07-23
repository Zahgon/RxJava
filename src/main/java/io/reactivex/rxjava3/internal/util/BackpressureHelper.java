/*
 * Copyright (c) 2016-present, RxJava Contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in
 * compliance with the License. You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software distributed under the License is
 * distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See
 * the License for the specific language governing permissions and limitations under the License.
 */
package io.reactivex.rxjava3.internal.util;

import java.util.concurrent.atomic.AtomicLong;
import io.reactivex.rxjava3.annotations.NonNull;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;

/**
 * Utility class to help with backpressure-related operations such as request aggregation.
 */
public final class BackpressureHelper {

    /**
     * Utility class.
     */
    private BackpressureHelper() {
        throw new IllegalStateException("No instances!");
    }

    public static long addCap(long a, long b) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static long multiplyCap(long a, long b) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static long add(@NonNull AtomicLong requested, long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static long addCancel(@NonNull AtomicLong requested, long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static long produced(@NonNull AtomicLong requested, long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static long producedCancel(@NonNull AtomicLong requested, long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
