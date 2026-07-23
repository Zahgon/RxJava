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
package io.reactivex.rxjava3.internal.observers;

import io.reactivex.rxjava3.annotations.NonNull;
import io.reactivex.rxjava3.core.SingleObserver;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.exceptions.*;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;

/**
 * Wraps another {@link SingleObserver} and catches exceptions thrown by its
 * {@code onSubscribe}, {@code onSuccess} or {@code onError} methods despite
 * the protocol forbids it.
 * <p>
 * Such exceptions are routed to the {@link RxJavaPlugins#onError(Throwable)} handler.
 *
 * @param <T> the element type of the sequence
 * @since 3.0.0
 */
public final class SafeSingleObserver<T> implements SingleObserver<T> {

    final SingleObserver<? super T> downstream;

    boolean onSubscribeFailed;

    public SafeSingleObserver(SingleObserver<? super T> downstream) {
        this.downstream = downstream;
    }

    @Override
    public void onSubscribe(@NonNull Disposable d) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onSuccess(@NonNull T t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onError(@NonNull Throwable e) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
