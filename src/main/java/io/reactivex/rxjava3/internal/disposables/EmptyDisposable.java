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
package io.reactivex.rxjava3.internal.disposables;

import io.reactivex.rxjava3.annotations.Nullable;
import io.reactivex.rxjava3.core.*;
import io.reactivex.rxjava3.operators.QueueDisposable;

/**
 * Represents a stateless empty Disposable that reports being always
 * empty and disposed.
 * <p>It is also async-fuseable but empty all the time.
 * <p>Since EmptyDisposable implements QueueDisposable and is empty,
 * don't use it in tests and then signal onNext with it;
 * use Disposables.empty() instead.
 */
public enum EmptyDisposable implements QueueDisposable<Object> {

    /**
     * Since EmptyDisposable implements QueueDisposable and is empty,
     * don't use it in tests and then signal onNext with it;
     * use Disposables.empty() instead.
     */
    INSTANCE,
    /**
     * An empty disposable that returns false for isDisposed.
     */
    NEVER;

    @Override
    public void dispose() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isDisposed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void complete(Observer<?> observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void complete(MaybeObserver<?> observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void error(Throwable e, Observer<?> observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void complete(CompletableObserver observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void error(Throwable e, CompletableObserver observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void error(Throwable e, SingleObserver<?> observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void error(Throwable e, MaybeObserver<?> observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean offer(Object value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean offer(Object v1, Object v2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Nullable
    @Override
    public Object poll() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public int requestFusion(int mode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
