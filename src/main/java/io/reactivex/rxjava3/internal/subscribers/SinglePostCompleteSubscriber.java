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
package io.reactivex.rxjava3.internal.subscribers;

import java.util.concurrent.atomic.AtomicLong;
import org.reactivestreams.*;
import io.reactivex.rxjava3.core.FlowableSubscriber;
import io.reactivex.rxjava3.internal.subscriptions.SubscriptionHelper;
import io.reactivex.rxjava3.internal.util.BackpressureHelper;

/**
 * Relays signals from upstream according to downstream requests and allows
 * signalling a final value followed by onComplete in a backpressure-aware manner.
 *
 * @param <T> the input value type
 * @param <R> the output value type
 */
public abstract class SinglePostCompleteSubscriber<T, R> extends AtomicLong implements FlowableSubscriber<T>, Subscription {

    private static final long serialVersionUID = 7917814472626990048L;

    /**
     * The downstream consumer.
     */
    protected final Subscriber<? super R> downstream;

    /**
     * The upstream subscription.
     */
    protected Subscription upstream;

    /**
     * The last value stored in case there is no request for it.
     */
    protected R value;

    /**
     * Number of values emitted so far.
     */
    protected long produced;

    /**
     * Masks out the 2^63 bit indicating a completed state.
     */
    static final long COMPLETE_MASK = Long.MIN_VALUE;

    /**
     * Masks out the lower 63 bit holding the current request amount.
     */
    static final long REQUEST_MASK = Long.MAX_VALUE;

    public SinglePostCompleteSubscriber(Subscriber<? super R> downstream) {
        this.downstream = downstream;
    }

    @Override
    public void onSubscribe(Subscription s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected final void complete(R n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void onDrop(R n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public final void request(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void cancel() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
