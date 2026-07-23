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

import io.reactivex.rxjava3.annotations.Nullable;
import io.reactivex.rxjava3.core.Observer;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;

/**
 * Represents a fuseable container for a single value.
 *
 * @param <T> the value type received and emitted
 */
public class DeferredScalarDisposable<T> extends BasicIntQueueDisposable<T> {

    private static final long serialVersionUID = -5502432239815349361L;

    /**
     * The target of the events.
     */
    protected final Observer<? super T> downstream;

    /**
     * The value stored temporarily when in fusion mode.
     */
    protected T value;

    /**
     * Indicates there was a call to complete(T).
     */
    static final int TERMINATED = 2;

    /**
     * Indicates the Disposable has been disposed.
     */
    static final int DISPOSED = 4;

    /**
     * Indicates this Disposable is in fusion mode and is currently empty.
     */
    static final int FUSED_EMPTY = 8;

    /**
     * Indicates this Disposable is in fusion mode and has a value.
     */
    static final int FUSED_READY = 16;

    /**
     * Indicates this Disposable is in fusion mode and its value has been consumed.
     */
    static final int FUSED_CONSUMED = 32;

    /**
     * Constructs a DeferredScalarDisposable by wrapping the Observer.
     * @param downstream the Observer to wrap, not null (not verified)
     */
    public DeferredScalarDisposable(Observer<? super T> downstream) {
        this.downstream = downstream;
    }

    @Override
    public final int requestFusion(int mode) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final void complete(T value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final void error(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final void complete() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Nullable
    @Override
    public final T poll() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public final boolean isEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public final void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void dispose() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final boolean tryDispose() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public final boolean isDisposed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
