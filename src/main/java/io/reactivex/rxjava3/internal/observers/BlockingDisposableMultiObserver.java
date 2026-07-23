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

import java.util.concurrent.CountDownLatch;
import io.reactivex.rxjava3.annotations.NonNull;
import io.reactivex.rxjava3.core.*;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.internal.disposables.*;
import io.reactivex.rxjava3.internal.util.BlockingHelper;

/**
 * Blocks until the upstream terminates and dispatches the outcome to
 * the actual observer.
 *
 * @param <T> the element type of the source
 * @since 3.0.0
 */
public final class BlockingDisposableMultiObserver<T> extends CountDownLatch implements MaybeObserver<T>, SingleObserver<T>, CompletableObserver, Disposable {

    T value;

    Throwable error;

    final SequentialDisposable upstream;

    public BlockingDisposableMultiObserver() {
        super(1);
        upstream = new SequentialDisposable();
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

    @Override
    public void onComplete() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void blockingConsume(CompletableObserver observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void blockingConsume(SingleObserver<? super T> observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void blockingConsume(MaybeObserver<? super T> observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
