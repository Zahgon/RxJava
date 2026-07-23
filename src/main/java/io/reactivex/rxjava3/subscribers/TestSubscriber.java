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
package io.reactivex.rxjava3.subscribers;

import java.util.concurrent.atomic.*;
import org.reactivestreams.*;
import io.reactivex.rxjava3.annotations.NonNull;
import io.reactivex.rxjava3.core.FlowableSubscriber;
import io.reactivex.rxjava3.internal.subscriptions.SubscriptionHelper;
import io.reactivex.rxjava3.observers.BaseTestConsumer;

/**
 * A {@link Subscriber} implementation that records events and allows making assertions about them.
 *
 * <p>You can override the {@link #onSubscribe(Subscription)}, {@link #onNext(Object)}, {@link #onError(Throwable)} and
 * {@link #onComplete()} methods but not the others (this is by design).
 *
 * <p>When calling the default request method, you are requesting on behalf of the
 * wrapped actual {@link Subscriber} if any.
 *
 * @param <T> the value type
 */
public class TestSubscriber<T> extends BaseTestConsumer<T, TestSubscriber<T>> implements FlowableSubscriber<T>, Subscription {

    /**
     * The actual subscriber to forward events to.
     */
    private final Subscriber<? super T> downstream;

    /**
     * Makes sure the incoming Subscriptions get cancelled immediately.
     */
    private volatile boolean cancelled;

    /**
     * Holds the current subscription if any.
     */
    private final AtomicReference<Subscription> upstream;

    /**
     * Holds the requested amount until a subscription arrives.
     */
    private final AtomicLong missedRequested;

    @NonNull
    public static <T> TestSubscriber<T> create() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static <T> TestSubscriber<T> create(long initialRequested) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> TestSubscriber<T> create(@NonNull Subscriber<? super T> delegate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * Constructs a non-forwarding {@code TestSubscriber} with an initial request value of {@link Long#MAX_VALUE}.
     */
    public TestSubscriber() {
        this(EmptySubscriber.INSTANCE, Long.MAX_VALUE);
    }

    /**
     * Constructs a non-forwarding {@code TestSubscriber} with the specified initial request value.
     * <p>The {@code TestSubscriber} doesn't validate the {@code initialRequest} amount so one can
     * test sources with invalid values as well.
     * @param initialRequest the initial request amount
     */
    public TestSubscriber(long initialRequest) {
        this(EmptySubscriber.INSTANCE, initialRequest);
    }

    /**
     * Constructs a forwarding {@code TestSubscriber} but leaves the requesting to the wrapped {@link Subscriber}.
     * @param downstream the actual {@code Subscriber} to forward events to
     */
    public TestSubscriber(@NonNull Subscriber<? super T> downstream) {
        this(downstream, Long.MAX_VALUE);
    }

    /**
     * Constructs a forwarding {@code TestSubscriber} with the specified initial request amount
     * and an actual {@link Subscriber} to forward events to.
     * <p>The {@code TestSubscriber} doesn't validate the initialRequest value so one can
     * test sources with invalid values as well.
     * @param actual the actual {@code Subscriber} to forward events to
     * @param initialRequest the initial request amount
     */
    public TestSubscriber(@NonNull Subscriber<? super T> actual, long initialRequest) {
        super();
        if (initialRequest < 0) {
            throw new IllegalArgumentException("Negative initial request not allowed");
        }
        this.downstream = actual;
        this.upstream = new AtomicReference<>();
        this.missedRequested = new AtomicLong(initialRequest);
    }

    @Override
    public void onSubscribe(@NonNull Subscription s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    protected void onStart() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void onNext(@NonNull T t) {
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

    @Override
    public final void request(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public final void cancel() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final boolean isCancelled() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected final void dispose() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected final boolean isDisposed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // state retrieval methods
    public final boolean hasSubscription() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    // assertion methods
    @Override
    protected final TestSubscriber<T> assertSubscribed() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public final TestSubscriber<T> requestMore(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * A subscriber that ignores all events and does not report errors.
     */
    enum EmptySubscriber implements FlowableSubscriber<Object> {

        INSTANCE;

        @Override
        public void onSubscribe(Subscription s) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void onNext(Object t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void onError(Throwable t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void onComplete() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
