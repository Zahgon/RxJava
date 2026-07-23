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
package io.reactivex.rxjava3.schedulers;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import io.reactivex.rxjava3.annotations.NonNull;

/**
 * Holds onto a value along with time information.
 *
 * @param <T> the value type
 */
public final class Timed<T> {

    final T value;

    final long time;

    final TimeUnit unit;

    /**
     * Constructs a {@code Timed} instance with the given value and time information.
     * @param value the value to hold
     * @param time the time to hold
     * @param unit the time unit, not null
     * @throws NullPointerException if {@code value} or {@code unit} is {@code null}
     */
    public Timed(@NonNull T value, long time, @NonNull TimeUnit unit) {
        this.value = Objects.requireNonNull(value, "value is null");
        this.time = time;
        this.unit = Objects.requireNonNull(unit, "unit is null");
    }

    @NonNull
    public T value() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public TimeUnit unit() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long time() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public long time(@NonNull TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object other) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int hashCode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
