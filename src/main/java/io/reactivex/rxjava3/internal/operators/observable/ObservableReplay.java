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
package io.reactivex.rxjava3.internal.operators.observable;

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.*;
import io.reactivex.rxjava3.core.*;
import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.core.Observer;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.exceptions.Exceptions;
import io.reactivex.rxjava3.functions.*;
import io.reactivex.rxjava3.internal.disposables.*;
import io.reactivex.rxjava3.internal.fuseable.HasUpstreamObservableSource;
import io.reactivex.rxjava3.internal.util.*;
import io.reactivex.rxjava3.observables.ConnectableObservable;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;
import io.reactivex.rxjava3.schedulers.Timed;

public final class ObservableReplay<T> extends ConnectableObservable<T> implements HasUpstreamObservableSource<T> {

    /**
     * The source observable.
     */
    final ObservableSource<T> source;

    /**
     * Holds the current subscriber that is, will be or just was subscribed to the source observable.
     */
    final AtomicReference<ReplayObserver<T>> current;

    /**
     * A factory that creates the appropriate buffer for the ReplayObserver.
     */
    final BufferSupplier<T> bufferFactory;

    final ObservableSource<T> onSubscribe;

    interface BufferSupplier<T> {

        ReplayBuffer<T> call();
    }

    @SuppressWarnings("rawtypes")
    static final BufferSupplier DEFAULT_UNBOUNDED_FACTORY = new UnBoundedFactory();

    public static <U, R> Observable<R> multicastSelector(final Supplier<? extends ConnectableObservable<U>> connectableFactory, final Function<? super Observable<U>, ? extends ObservableSource<R>> selector) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    public static <T> ConnectableObservable<T> createFrom(ObservableSource<? extends T> source) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> ConnectableObservable<T> create(ObservableSource<T> source, final int bufferSize, boolean eagerTruncate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> ConnectableObservable<T> create(ObservableSource<T> source, long maxAge, TimeUnit unit, Scheduler scheduler, boolean eagerTruncate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> ConnectableObservable<T> create(ObservableSource<T> source, final long maxAge, final TimeUnit unit, final Scheduler scheduler, final int bufferSize, boolean eagerTruncate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static <T> ConnectableObservable<T> create(ObservableSource<T> source, final BufferSupplier<T> bufferFactory) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private ObservableReplay(ObservableSource<T> onSubscribe, ObservableSource<T> source, final AtomicReference<ReplayObserver<T>> current, final BufferSupplier<T> bufferFactory) {
        this.onSubscribe = onSubscribe;
        this.source = source;
        this.current = current;
        this.bufferFactory = bufferFactory;
    }

    @Override
    public ObservableSource<T> source() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void reset() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    protected void subscribeActual(Observer<? super T> observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void connect(Consumer<? super Disposable> connection) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("rawtypes")
    static final class ReplayObserver<T> extends AtomicReference<Disposable> implements Observer<T>, Disposable {

        private static final long serialVersionUID = -533785617179540163L;

        /**
         * Holds notifications from upstream.
         */
        final ReplayBuffer<T> buffer;

        /**
         * Indicates this Observer received a terminal event.
         */
        boolean done;

        /**
         * Indicates an empty array of inner observers.
         */
        static final InnerDisposable[] EMPTY = new InnerDisposable[0];

        /**
         * Indicates a terminated ReplayObserver.
         */
        static final InnerDisposable[] TERMINATED = new InnerDisposable[0];

        /**
         * Tracks the subscribed observers.
         */
        final AtomicReference<InnerDisposable[]> observers;

        /**
         * Atomically changed from false to true by connect to make sure the
         * connection is only performed by one thread.
         */
        final AtomicBoolean shouldConnect;

        /**
         * The current connection.
         */
        final AtomicReference<ReplayObserver<T>> current;

        ReplayObserver(ReplayBuffer<T> buffer, AtomicReference<ReplayObserver<T>> current) {
            this.buffer = buffer;
            this.current = current;
            this.observers = new AtomicReference<>(EMPTY);
            this.shouldConnect = new AtomicBoolean();
        }

        @Override
        public boolean isDisposed() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void dispose() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        boolean add(InnerDisposable<T> producer) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void remove(InnerDisposable<T> producer) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void onSubscribe(Disposable p) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void onNext(T t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void onError(Throwable e) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public void onComplete() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void replay() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void replayFinal() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    /**
     * A Disposable that manages the disposed state of a
     * child Observer in thread-safe manner.
     * @param <T> the value type
     */
    static final class InnerDisposable<T> extends AtomicInteger implements Disposable {

        private static final long serialVersionUID = 2728361546769921047L;

        /**
         * The parent subscriber-to-source used to allow removing the child in case of
         * child dispose() call.
         */
        final ReplayObserver<T> parent;

        /**
         * The actual child subscriber.
         */
        final Observer<? super T> child;

        /**
         * Holds an object that represents the current location in the buffer.
         * Guarded by the emitter loop.
         */
        Object index;

        volatile boolean cancelled;

        InnerDisposable(ReplayObserver<T> parent, Observer<? super T> child) {
            this.parent = parent;
            this.child = child;
        }

        @Override
        public boolean isDisposed() {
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
         * @param value the value to be stored in the buffer
         */
        void next(T value);

        /**
         * Adds a terminal exception to the buffer.
         * @param e the error to be stored in the buffer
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
         * @param output the receiver of the buffered events
         */
        void replay(InnerDisposable<T> output);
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
        public void replay(InnerDisposable<T> output) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    /**
     * Represents a node in a bounded replay buffer's linked list.
     */
    static final class Node extends AtomicReference<Node> {

        private static final long serialVersionUID = 245354315435971818L;

        final Object value;

        Node(Object value) {
            this.value = value;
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

        Node tail;

        int size;

        final boolean eagerTruncate;

        BoundedReplayBuffer(boolean eagerTruncate) {
            this.eagerTruncate = eagerTruncate;
            Node n = new Node(null);
            tail = n;
            set(n);
        }

        final void addLast(Node n) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        final void removeFirst() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        final void trimHead() {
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

        @Override
        public final void replay(InnerDisposable<T> output) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        Object enterTransform(Object value) {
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
        Object enterTransform(Object value) {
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

    static final class UnBoundedFactory implements BufferSupplier<Object> {

        @Override
        public ReplayBuffer<Object> call() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class DisposeConsumer<R> implements Consumer<Disposable> {

        private final ObserverResourceWrapper<R> srw;

        DisposeConsumer(ObserverResourceWrapper<R> srw) {
            this.srw = srw;
        }

        @Override
        public void accept(Disposable r) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class ReplayBufferSupplier<T> implements BufferSupplier<T> {

        final int bufferSize;

        final boolean eagerTruncate;

        ReplayBufferSupplier(int bufferSize, boolean eagerTruncate) {
            this.bufferSize = bufferSize;
            this.eagerTruncate = eagerTruncate;
        }

        @Override
        public ReplayBuffer<T> call() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class ScheduledReplaySupplier<T> implements BufferSupplier<T> {

        private final int bufferSize;

        private final long maxAge;

        private final TimeUnit unit;

        private final Scheduler scheduler;

        final boolean eagerTruncate;

        ScheduledReplaySupplier(int bufferSize, long maxAge, TimeUnit unit, Scheduler scheduler, boolean eagerTruncate) {
            this.bufferSize = bufferSize;
            this.maxAge = maxAge;
            this.unit = unit;
            this.scheduler = scheduler;
            this.eagerTruncate = eagerTruncate;
        }

        @Override
        public ReplayBuffer<T> call() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class ReplaySource<T> implements ObservableSource<T> {

        private final AtomicReference<ReplayObserver<T>> curr;

        private final BufferSupplier<T> bufferFactory;

        ReplaySource(AtomicReference<ReplayObserver<T>> curr, BufferSupplier<T> bufferFactory) {
            this.curr = curr;
            this.bufferFactory = bufferFactory;
        }

        @Override
        public void subscribe(Observer<? super T> child) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class MulticastReplay<R, U> extends Observable<R> {

        private final Supplier<? extends ConnectableObservable<U>> connectableFactory;

        private final Function<? super Observable<U>, ? extends ObservableSource<R>> selector;

        MulticastReplay(Supplier<? extends ConnectableObservable<U>> connectableFactory, Function<? super Observable<U>, ? extends ObservableSource<R>> selector) {
            this.connectableFactory = connectableFactory;
            this.selector = selector;
        }

        @Override
        protected void subscribeActual(Observer<? super R> child) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
