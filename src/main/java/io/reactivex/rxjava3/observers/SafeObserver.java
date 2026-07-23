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
package io.reactivex.rxjava3.observers;

import io.reactivex.rxjava3.annotations.NonNull;
import io.reactivex.rxjava3.core.Observer;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.exceptions.*;
import io.reactivex.rxjava3.internal.disposables.*;
import io.reactivex.rxjava3.internal.util.ExceptionHelper;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;

/**
 * Wraps another {@link Observer} and ensures all {@code onXXX} methods conform the protocol
 * (except the requirement for serialized access).
 *
 * @param <T> the value type
 */
public final class SafeObserver<T> implements Observer<T>, Disposable {

    /**
     * The actual Subscriber.
     */
    final Observer<? super T> downstream;

    /**
     * The subscription.
     */
    Disposable upstream;

    /**
     * Indicates a terminal state.
     */
    boolean done;

    /**
     * Constructs a {@code SafeObserver} by wrapping the given actual {@link Observer}.
     * @param downstream the actual {@code Observer} to wrap, not {@code null} (not validated)
     */
    public SafeObserver(@NonNull Observer<? super T> downstream) {
        this.downstream = downstream;
    }

    @Override
    public void onSubscribe(@NonNull Disposable d) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void dispose() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isDisposed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onNext(@NonNull T t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void onNextNoSubscription() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onError(@NonNull Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onComplete() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void onCompleteNoSubscription() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
