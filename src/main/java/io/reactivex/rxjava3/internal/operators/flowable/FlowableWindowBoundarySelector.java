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
package io.reactivex.rxjava3.internal.operators.flowable;

import java.util.*;
import java.util.concurrent.atomic.*;
import org.reactivestreams.*;
import io.reactivex.rxjava3.core.*;
import io.reactivex.rxjava3.disposables.*;
import io.reactivex.rxjava3.exceptions.*;
import io.reactivex.rxjava3.functions.Function;
import io.reactivex.rxjava3.internal.queue.MpscLinkedQueue;
import io.reactivex.rxjava3.internal.subscriptions.SubscriptionHelper;
import io.reactivex.rxjava3.internal.util.*;
import io.reactivex.rxjava3.operators.SimplePlainQueue;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;
import io.reactivex.rxjava3.processors.UnicastProcessor;

public final class FlowableWindowBoundarySelector<T, B, V> extends AbstractFlowableWithUpstream<T, Flowable<T>> {

    final Publisher<B> open;

    final Function<? super B, ? extends Publisher<V>> closingIndicator;

    final int bufferSize;

    public FlowableWindowBoundarySelector(Flowable<T> source, Publisher<B> open, Function<? super B, ? extends Publisher<V>> closingIndicator, int bufferSize) {
        super(source);
        this.open = open;
        this.closingIndicator = closingIndicator;
        this.bufferSize = bufferSize;
    }

    @Override
    protected void subscribeActual(Subscriber<? super Flowable<T>> s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class WindowBoundaryMainSubscriber<T, B, V> extends AtomicInteger implements FlowableSubscriber<T>, Subscription, Runnable {

        private static final long serialVersionUID = 8646217640096099753L;

        final Subscriber<? super Flowable<T>> downstream;

        final Publisher<B> open;

        final Function<? super B, ? extends Publisher<V>> closingIndicator;

        final int bufferSize;

        final CompositeDisposable resources;

        final WindowStartSubscriber<B> startSubscriber;

        final List<UnicastProcessor<T>> windows;

        final SimplePlainQueue<Object> queue;

        final AtomicLong windowCount;

        final AtomicBoolean downstreamCancelled;

        final AtomicLong requested;

        long emitted;

        volatile boolean upstreamCanceled;

        volatile boolean upstreamDone;

        volatile boolean openDone;

        final AtomicThrowable error;

        Subscription upstream;

        WindowBoundaryMainSubscriber(Subscriber<? super Flowable<T>> actual, Publisher<B> open, Function<? super B, ? extends Publisher<V>> closingIndicator, int bufferSize) {
            this.downstream = actual;
            this.queue = new MpscLinkedQueue<>();
            this.open = open;
            this.closingIndicator = closingIndicator;
            this.bufferSize = bufferSize;
            this.resources = new CompositeDisposable();
            this.windows = new ArrayList<>();
            this.windowCount = new AtomicLong(1L);
            this.downstreamCancelled = new AtomicBoolean();
            this.error = new AtomicThrowable();
            this.startSubscriber = new WindowStartSubscriber<>(this);
            this.requested = new AtomicLong();
        }

        @Override
        public void onSubscribe(Subscription s) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void onNext(T t) {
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

        @Override
        public void request(long n) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void cancel() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void run() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void open(B startValue) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void openError(Throwable t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void openComplete() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void close(WindowEndSubscriberIntercept<T, V> what) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void closeError(Throwable t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void drain() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void terminateDownstream(Subscriber<?> downstream) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        static final class WindowStartItem<B> {

            final B item;

            WindowStartItem(B item) {
                this.item = item;
            }
        }

        static final class WindowStartSubscriber<B> extends AtomicReference<Subscription> implements FlowableSubscriber<B> {

            private static final long serialVersionUID = -3326496781427702834L;

            final WindowBoundaryMainSubscriber<?, B, ?> parent;

            WindowStartSubscriber(WindowBoundaryMainSubscriber<?, B, ?> parent) {
                this.parent = parent;
            }

            @Override
            public void onSubscribe(Subscription s) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void onNext(B t) {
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

            void cancel() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }

        static final class WindowEndSubscriberIntercept<T, V> extends Flowable<T> implements FlowableSubscriber<V>, Disposable {

            final WindowBoundaryMainSubscriber<T, ?, V> parent;

            final UnicastProcessor<T> window;

            final AtomicReference<Subscription> upstream;

            final AtomicBoolean once;

            WindowEndSubscriberIntercept(WindowBoundaryMainSubscriber<T, ?, V> parent, UnicastProcessor<T> window) {
                this.parent = parent;
                this.window = window;
                this.upstream = new AtomicReference<>();
                this.once = new AtomicBoolean();
            }

            @Override
            public void onSubscribe(Subscription s) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void onNext(V t) {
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

            @Override
            public void dispose() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public boolean isDisposed() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            protected void subscribeActual(Subscriber<? super T> s) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            boolean tryAbandon() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }
    }
}
