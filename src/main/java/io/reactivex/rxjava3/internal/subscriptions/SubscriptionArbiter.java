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

import java.util.Objects;
import java.util.concurrent.atomic.*;
import org.reactivestreams.Subscription;
import io.reactivex.rxjava3.internal.util.BackpressureHelper;

/**
 * Arbitrates requests and cancellation between Subscriptions.
 */
public class SubscriptionArbiter extends AtomicInteger implements Subscription {

    private static final long serialVersionUID = -2189523197179400958L;

    /**
     * The current subscription which may null if no Subscriptions have been set.
     */
    Subscription actual;

    /**
     * The current outstanding request amount.
     */
    long requested;

    final AtomicReference<Subscription> missedSubscription;

    final AtomicLong missedRequested;

    final AtomicLong missedProduced;

    final boolean cancelOnReplace;

    volatile boolean cancelled;

    protected boolean unbounded;

    public SubscriptionArbiter(boolean cancelOnReplace) {
        this.cancelOnReplace = cancelOnReplace;
        missedSubscription = new AtomicReference<>();
        missedRequested = new AtomicLong();
        missedProduced = new AtomicLong();
    }

    public final void setSubscription(Subscription s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public final void request(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final void produced(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void cancel() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    final void drain() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    final void drainLoop() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final boolean isUnbounded() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final boolean isCancelled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
