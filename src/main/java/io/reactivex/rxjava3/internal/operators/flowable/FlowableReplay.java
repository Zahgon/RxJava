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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.*;
import org.reactivestreams.*;
import io.reactivex.rxjava3.core.*;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.exceptions.Exceptions;
import io.reactivex.rxjava3.flowables.ConnectableFlowable;
import io.reactivex.rxjava3.functions.*;
import io.reactivex.rxjava3.internal.fuseable.HasUpstreamPublisher;
import io.reactivex.rxjava3.internal.subscribers.SubscriberResourceWrapper;
import io.reactivex.rxjava3.internal.subscriptions.*;
import io.reactivex.rxjava3.internal.util.*;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;
import io.reactivex.rxjava3.schedulers.Timed;

public final class FlowableReplay<T> extends ConnectableFlowable<T> implements HasUpstreamPublisher<T> {

    /**
     * The source observable.
     */
    final Flowable<T> source;

    /**
     * Holds the current subscriber that is, will be or just was subscribed to the source observable.
     */
    final AtomicReference<ReplaySubscriber<T>> current;

    /**
     * A factory that creates the appropriate buffer for the ReplaySubscriber.
     */
    final Supplier<? extends ReplayBuffer<T>> bufferFactory;

    final Publisher<T> onSubscribe;

    @SuppressWarnings("rawtypes")
    static final Supplier DEFAULT_UNBOUNDED_FACTORY = new DefaultUnboundedFactory();

    public static <U, R> Flowable<R> multicastSelector(final Supplier<? extends ConnectableFlowable<U>> connectableFactory, final Function<? super Flowable<U>, ? extends Publisher<R>> selector) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    public static <T> ConnectableFlowable<T> createFrom(Flowable<? extends T> source) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> ConnectableFlowable<T> create(Flowable<T> source, final int bufferSize, boolean eagerTruncate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> ConnectableFlowable<T> create(Flowable<T> source, long maxAge, TimeUnit unit, Scheduler scheduler, boolean eagerTruncate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> ConnectableFlowable<T> create(Flowable<T> source, final long maxAge, final TimeUnit unit, final Scheduler scheduler, final int bufferSize, boolean eagerTruncate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T> ConnectableFlowable<T> create(Flowable<T> source, final Supplier<? extends ReplayBuffer<T>> bufferFactory) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private FlowableReplay(Publisher<T> onSubscribe, Flowable<T> source, final AtomicReference<ReplaySubscriber<T>> current, final Supplier<? extends ReplayBuffer<T>> bufferFactory) {
        this.onSubscribe = onSubscribe;
        this.source = source;
        this.current = current;
        this.bufferFactory = bufferFactory;
    }

    @Override
    public Publisher<T> source() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void subscribeActual(Subscriber<? super T> s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void connect(Consumer<? super Disposable> connection) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("rawtypes")
    static final class ReplaySubscriber<T> extends AtomicReference<Subscription> implements FlowableSubscriber<T>, Disposable {

        private static final long serialVersionUID = 7224554242710036740L;

        /**
         * Holds notifications from upstream.
         */
        final ReplayBuffer<T> buffer;

        /**
         * Indicates this Subscriber received a terminal event.
         */
        boolean done;

        /**
         * Indicates an empty array of inner subscriptions.
         */
        static final InnerSubscription[] EMPTY = new InnerSubscription[0];

        /**
         * Indicates a terminated ReplaySubscriber.
         */
        static final InnerSubscription[] TERMINATED = new InnerSubscription[0];

        /**
         * Tracks the subscribed InnerSubscriptions.
         */
        final AtomicReference<InnerSubscription<T>[]> subscribers;

        /**
         * Atomically changed from false to true by connect to make sure the
         * connection is only performed by one thread.
         */
        final AtomicBoolean shouldConnect;

        final AtomicInteger management;

        /**
         * Tracks the amount already requested from the upstream.
         */
        long requestedFromUpstream;

        /**
         * The current connection.
         */
        final AtomicReference<ReplaySubscriber<T>> current;

        @SuppressWarnings("unchecked")
        ReplaySubscriber(ReplayBuffer<T> buffer, AtomicReference<ReplaySubscriber<T>> current) {
            this.buffer = buffer;
            this.current = current;
            this.management = new AtomicInteger();
            this.subscribers = new AtomicReference<>(EMPTY);
            this.shouldConnect = new AtomicBoolean();
        }

        @Override
        public boolean isDisposed() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @SuppressWarnings("unchecked")
        @Override
        public void dispose() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @SuppressWarnings("unchecked")
        boolean add(InnerSubscription<T> producer) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @SuppressWarnings("unchecked")
        void remove(InnerSubscription<T> p) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void onSubscribe(Subscription p) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void onNext(T t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @SuppressWarnings("unchecked")
        @Override
        public void onError(Throwable e) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @SuppressWarnings("unchecked")
        @Override
        public void onComplete() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void manageRequests() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    /**
     * A Subscription that manages the request and cancellation state of a
     * child subscriber in thread-safe manner.
     * @param <T> the value type
     */
    static final class InnerSubscription<T> extends AtomicLong implements Subscription, Disposable {

        private static final long serialVersionUID = -4453897557930727610L;

        /**
         * The parent subscriber-to-source used to allow removing the child in case of
         * child cancellation.
         */
        final ReplaySubscriber<T> parent;

        /**
         * The actual child subscriber.
         */
        final Subscriber<? super T> child;

        /**
         * Holds an object that represents the current location in the buffer.
         * Guarded by the emitter loop.
         */
        Object index;

        /**
         * Keeps the sum of all requested amounts.
         */
        final AtomicLong totalRequested;

        /**
         * Indicates an emission state. Guarded by this.
         */
        boolean emitting;

        /**
         * Indicates a missed update. Guarded by this.
         */
        boolean missed;

        /**
         * Indicates this child has been cancelled: the state is swapped in atomically and
         * will prevent the dispatch() to emit (too many) values to a terminated child subscriber.
         */
        static final long CANCELLED = Long.MIN_VALUE;

        InnerSubscription(ReplaySubscriber<T> parent, Subscriber<? super T> child) {
            this.parent = parent;
            this.child = child;
            this.totalRequested = new AtomicLong();
        }

        @Override
        public void request(long n) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public long produced(long n) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public boolean isDisposed() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void cancel() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void dispose() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @SuppressWarnings("unchecked")
        <U> U index() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    /**
     * The interface for interacting with various buffering logic.
     *
     * @param <T> the value type
     */
    interface ReplayBuffer<T> {

        /**
         * Adds a regular value to the buffer.
         * @param value the next value to store
         */
        void next(T value);

        /**
         * Adds a terminal exception to the buffer.
         * @param e the Throwable instance
         */
        void error(Throwable e);

        /**
         * Adds a completion event to the buffer.
         */
        void complete();

        /**
         * Tries to replay the buffered values to the
         * subscriber inside the output if there
         * is new value and requests available at the
         * same time.
         * @param output the receiver of the events
         */
        void replay(InnerSubscription<T> output);
    }

    /**
     * Holds an unbounded list of events.
     *
     * @param <T> the value type
     */
    static final class UnboundedReplayBuffer<T> extends ArrayList<Object> implements ReplayBuffer<T> {

        private static final long serialVersionUID = 7063189396499112664L;

        /**
         * The total number of events in the buffer.
         */
        volatile int size;

        UnboundedReplayBuffer(int capacityHint) {
            super(capacityHint);
        }

        @Override
        public void next(T value) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void error(Throwable e) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void complete() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void replay(InnerSubscription<T> output) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    /**
     * Represents a node in a bounded replay buffer's linked list.
     */
    static final class Node extends AtomicReference<Node> {

        private static final long serialVersionUID = 245354315435971818L;

        final Object value;

        final long index;

        Node(Object value, long index) {
            this.value = value;
            this.index = index;
        }
    }

    /**
     * Base class for bounded buffering with options to specify an
     * enter and leave transforms and custom truncation behavior.
     *
     * @param <T> the value type
     */
    abstract static class BoundedReplayBuffer<T> extends AtomicReference<Node> implements ReplayBuffer<T> {

        private static final long serialVersionUID = 2346567790059478686L;

        final boolean eagerTruncate;

        Node tail;

        int size;

        long index;

        BoundedReplayBuffer(boolean eagerTruncate) {
            this.eagerTruncate = eagerTruncate;
            Node n = new Node(null, 0);
            tail = n;
            set(n);
        }

        final void addLast(Node n) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        final void removeFirst() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        /* test */
        final void removeSome(int n) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        final void setFirst(Node n) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public final void next(T value) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public final void error(Throwable e) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public final void complete() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        final void trimHead() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public final void replay(InnerSubscription<T> output) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        Object enterTransform(Object value, boolean terminal) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        Object leaveTransform(Object value) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        /**
         * Override this method to truncate a non-terminated buffer
         * based on its current properties.
         */
        abstract void truncate();

        void truncateFinal() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        /* test */
        final void collect(Collection<? super T> output) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        /* test */
        boolean hasError() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        /* test */
        boolean hasCompleted() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        Node getHead() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    /**
     * A bounded replay buffer implementation with size limit only.
     *
     * @param <T> the value type
     */
    static final class SizeBoundReplayBuffer<T> extends BoundedReplayBuffer<T> {

        private static final long serialVersionUID = -5898283885385201806L;

        final int limit;

        SizeBoundReplayBuffer(int limit, boolean eagerTruncate) {
            super(eagerTruncate);
            this.limit = limit;
        }

        @Override
        void truncate() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
        // no need for final truncation because values are truncated one by one
    }

    /**
     * Size and time bound replay buffer.
     *
     * @param <T> the buffered value type
     */
    static final class SizeAndTimeBoundReplayBuffer<T> extends BoundedReplayBuffer<T> {

        private static final long serialVersionUID = 3457957419649567404L;

        final Scheduler scheduler;

        final long maxAge;

        final TimeUnit unit;

        final int limit;

        SizeAndTimeBoundReplayBuffer(int limit, long maxAge, TimeUnit unit, Scheduler scheduler, boolean eagerTruncate) {
            super(eagerTruncate);
            this.scheduler = scheduler;
            this.limit = limit;
            this.maxAge = maxAge;
            this.unit = unit;
        }

        @Override
        Object enterTransform(Object value, boolean terminal) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        Object leaveTransform(Object value) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        void truncate() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        void truncateFinal() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        Node getHead() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class MulticastFlowable<R, U> extends Flowable<R> {

        private final Supplier<? extends ConnectableFlowable<U>> connectableFactory;

        private final Function<? super Flowable<U>, ? extends Publisher<R>> selector;

        MulticastFlowable(Supplier<? extends ConnectableFlowable<U>> connectableFactory, Function<? super Flowable<U>, ? extends Publisher<R>> selector) {
            this.connectableFactory = connectableFactory;
            this.selector = selector;
        }

        @Override
        protected void subscribeActual(Subscriber<? super R> child) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        final class DisposableConsumer implements Consumer<Disposable> {

            private final SubscriberResourceWrapper<R> srw;

            DisposableConsumer(SubscriberResourceWrapper<R> srw) {
                this.srw = srw;
            }

            @Override
            public void accept(Disposable r) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }
    }

    static final class ReplayBufferSupplier<T> implements Supplier<ReplayBuffer<T>> {

        final int bufferSize;

        final boolean eagerTruncate;

        ReplayBufferSupplier(int bufferSize, boolean eagerTruncate) {
            this.bufferSize = bufferSize;
            this.eagerTruncate = eagerTruncate;
        }

        @Override
        public ReplayBuffer<T> get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class ScheduledReplayBufferSupplier<T> implements Supplier<ReplayBuffer<T>> {

        private final int bufferSize;

        private final long maxAge;

        private final TimeUnit unit;

        private final Scheduler scheduler;

        final boolean eagerTruncate;

        ScheduledReplayBufferSupplier(int bufferSize, long maxAge, TimeUnit unit, Scheduler scheduler, boolean eagerTruncate) {
            this.bufferSize = bufferSize;
            this.maxAge = maxAge;
            this.unit = unit;
            this.scheduler = scheduler;
            this.eagerTruncate = eagerTruncate;
        }

        @Override
        public ReplayBuffer<T> get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class ReplayPublisher<T> implements Publisher<T> {

        private final AtomicReference<ReplaySubscriber<T>> curr;

        private final Supplier<? extends ReplayBuffer<T>> bufferFactory;

        ReplayPublisher(AtomicReference<ReplaySubscriber<T>> curr, Supplier<? extends ReplayBuffer<T>> bufferFactory) {
            this.curr = curr;
            this.bufferFactory = bufferFactory;
        }

        @Override
        public void subscribe(Subscriber<? super T> child) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class DefaultUnboundedFactory implements Supplier<Object> {

        @Override
        public Object get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
