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
package io.reactivex.rxjava3.core;

import io.reactivex.rxjava3.annotations.*;
import io.reactivex.rxjava3.internal.util.NotificationLite;
import java.util.Objects;

/**
 * Represents the reactive signal types: {@code onNext}, {@code onError} and {@code onComplete} and
 * holds their parameter values (a value, a {@link Throwable}, nothing).
 * @param <T> the value type
 */
public final class Notification<T> {

    final Object value;

    /**
     * Not meant to be implemented externally.
     * @param value the value to carry around in the notification, not {@code null}
     */
    private Notification(@Nullable Object value) {
        this.value = value;
    }

    public boolean isOnComplete() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isOnError() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isOnNext() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    @Nullable
    public T getValue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Nullable
    public Throwable getError() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean equals(Object obj) {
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

    @NonNull
    public static <@NonNull T> Notification<T> createOnNext(T value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static <T> Notification<T> createOnError(@NonNull Throwable error) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    @NonNull
    public static <T> Notification<T> createOnComplete() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * The singleton instance for createOnComplete.
     */
    static final Notification<Object> COMPLETE = new Notification<>(null);
}
