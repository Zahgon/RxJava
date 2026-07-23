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
package io.reactivex.rxjava3.disposables;

import io.reactivex.rxjava3.annotations.NonNull;
import io.reactivex.rxjava3.functions.Action;
import io.reactivex.rxjava3.internal.disposables.EmptyDisposable;
import io.reactivex.rxjava3.internal.functions.Functions;
import org.reactivestreams.Subscription;
import java.util.Objects;
import java.util.concurrent.Future;

/**
 * Represents a disposable resource.
 */
public interface Disposable {

    /**
     * Dispose the resource, the operation should be idempotent.
     */
    void dispose();

    /**
     * Returns true if this resource has been disposed.
     * @return true if this resource has been disposed
     */
    boolean isDisposed();

    @NonNull
    static Disposable fromRunnable(@NonNull Runnable run) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    static Disposable fromAction(@NonNull Action action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    static Disposable fromFuture(@NonNull Future<?> future) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    static Disposable fromFuture(@NonNull Future<?> future, boolean allowInterrupt) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    static Disposable fromSubscription(@NonNull Subscription subscription) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    static Disposable fromAutoCloseable(@NonNull AutoCloseable autoCloseable) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    static AutoCloseable toAutoCloseable(@NonNull Disposable disposable) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    static Disposable empty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    static Disposable disposed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
