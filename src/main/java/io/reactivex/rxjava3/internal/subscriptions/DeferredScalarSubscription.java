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
package io.reactivex.rxjava3.internal.subscriptions;

import org.reactivestreams.Subscriber;
import io.reactivex.rxjava3.annotations.*;

/**
 * A subscription that signals a single value eventually.
 * <p>
 * Note that the class leaks all methods of {@link java.util.concurrent.atomic.AtomicLong}.
 * Use {@link #complete(Object)} to signal the single value.
 * <p>
 * The this atomic integer stores a bit field:<br>
 * bit 0: indicates that there is a value available<br>
 * bit 1: indicates that there was a request made<br>
 * bit 2: indicates there was a cancellation, exclusively set<br>
 * bit 3: indicates in fusion mode but no value yet, exclusively set<br>
 * bit 4: indicates in fusion mode and value is available, exclusively set<br>
 * bit 5: indicates in fusion mode and value has been consumed, exclusively set<br>
 * Where exclusively set means any other bits are 0 when that bit is set.
 * @param <T> the value type
 */
public class DeferredScalarSubscription<@NonNull T> extends BasicIntQueueSubscription<T> {

    private static final long serialVersionUID = -2151279923272604993L;

    /**
     * The Subscriber to emit the value to.
     */
    protected final Subscriber<? super T> downstream;

    /**
     * The value is stored here if there is no request yet or in fusion mode.
     */
    protected T value;

    /**
     * Indicates this Subscription has no value and not requested yet.
     */
    static final int NO_REQUEST_NO_VALUE = 0;

    /**
     * Indicates this Subscription has a value but not requested yet.
     */
    static final int NO_REQUEST_HAS_VALUE = 1;

    /**
     * Indicates this Subscription has been requested but there is no value yet.
     */
    static final int HAS_REQUEST_NO_VALUE = 2;

    /**
     * Indicates this Subscription has both request and value.
     */
    static final int HAS_REQUEST_HAS_VALUE = 3;

    /**
     * Indicates the Subscription has been cancelled.
     */
    static final int CANCELLED = 4;

    /**
     * Indicates this Subscription is in fusion mode and is currently empty.
     */
    static final int FUSED_EMPTY = 8;

    /**
     * Indicates this Subscription is in fusion mode and has a value.
     */
    static final int FUSED_READY = 16;

    /**
     * Indicates this Subscription is in fusion mode and its value has been consumed.
     */
    static final int FUSED_CONSUMED = 32;

    /**
     * Creates a DeferredScalarSubscription by wrapping the given Subscriber.
     * @param downstream the Subscriber to wrap, not null (not verified)
     */
    public DeferredScalarSubscription(Subscriber<? super T> downstream) {
        this.downstream = downstream;
    }

    @Override
    public final void request(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final void complete(T v) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public final int requestFusion(int mode) {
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
    public void cancel() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final boolean isCancelled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final boolean tryCancel() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
