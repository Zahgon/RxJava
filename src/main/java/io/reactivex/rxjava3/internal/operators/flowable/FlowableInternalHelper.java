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

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.reactivestreams.*;
import io.reactivex.rxjava3.core.*;
import io.reactivex.rxjava3.flowables.ConnectableFlowable;
import io.reactivex.rxjava3.functions.*;
import io.reactivex.rxjava3.internal.functions.*;

/**
 * Helper utility class to support Flowable with inner classes.
 */
public final class FlowableInternalHelper {

    /**
     * Utility class.
     */
    private FlowableInternalHelper() {
        throw new IllegalStateException("No instances!");
    }

    static final class SimpleGenerator<T, S> implements BiFunction<S, Emitter<T>, S> {

        final Consumer<Emitter<T>> consumer;

        SimpleGenerator(Consumer<Emitter<T>> consumer) {
            this.consumer = consumer;
        }

        @Override
        public S apply(S t1, Emitter<T> t2) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T, S> BiFunction<S, Emitter<T>, S> simpleGenerator(Consumer<Emitter<T>> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class SimpleBiGenerator<T, S> implements BiFunction<S, Emitter<T>, S> {

        final BiConsumer<S, Emitter<T>> consumer;

        SimpleBiGenerator(BiConsumer<S, Emitter<T>> consumer) {
            this.consumer = consumer;
        }

        @Override
        public S apply(S t1, Emitter<T> t2) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T, S> BiFunction<S, Emitter<T>, S> simpleBiGenerator(BiConsumer<S, Emitter<T>> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class ItemDelayFunction<T, U> implements Function<T, Publisher<T>> {

        final Function<? super T, ? extends Publisher<U>> itemDelay;

        ItemDelayFunction(Function<? super T, ? extends Publisher<U>> itemDelay) {
            this.itemDelay = itemDelay;
        }

        @Override
        public Publisher<T> apply(final T v) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T, U> Function<T, Publisher<T>> itemDelay(final Function<? super T, ? extends Publisher<U>> itemDelay) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class SubscriberOnNext<T> implements Consumer<T> {

        final Subscriber<T> subscriber;

        SubscriberOnNext(Subscriber<T> subscriber) {
            this.subscriber = subscriber;
        }

        @Override
        public void accept(T v) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class SubscriberOnError<T> implements Consumer<Throwable> {

        final Subscriber<T> subscriber;

        SubscriberOnError(Subscriber<T> subscriber) {
            this.subscriber = subscriber;
        }

        @Override
        public void accept(Throwable v) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class SubscriberOnComplete<T> implements Action {

        final Subscriber<T> subscriber;

        SubscriberOnComplete(Subscriber<T> subscriber) {
            this.subscriber = subscriber;
        }

        @Override
        public void run() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T> Consumer<T> subscriberOnNext(Subscriber<T> subscriber) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> Consumer<Throwable> subscriberOnError(Subscriber<T> subscriber) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> Action subscriberOnComplete(Subscriber<T> subscriber) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class FlatMapWithCombinerInner<U, R, T> implements Function<U, R> {

        private final BiFunction<? super T, ? super U, ? extends R> combiner;

        private final T t;

        FlatMapWithCombinerInner(BiFunction<? super T, ? super U, ? extends R> combiner, T t) {
            this.combiner = combiner;
            this.t = t;
        }

        @Override
        public R apply(U w) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class FlatMapWithCombinerOuter<T, R, U> implements Function<T, Publisher<R>> {

        private final BiFunction<? super T, ? super U, ? extends R> combiner;

        private final Function<? super T, ? extends Publisher<? extends U>> mapper;

        FlatMapWithCombinerOuter(BiFunction<? super T, ? super U, ? extends R> combiner, Function<? super T, ? extends Publisher<? extends U>> mapper) {
            this.combiner = combiner;
            this.mapper = mapper;
        }

        @Override
        public Publisher<R> apply(final T t) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T, U, R> Function<T, Publisher<R>> flatMapWithCombiner(final Function<? super T, ? extends Publisher<? extends U>> mapper, final BiFunction<? super T, ? super U, ? extends R> combiner) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class FlatMapIntoIterable<T, U> implements Function<T, Publisher<U>> {

        private final Function<? super T, ? extends Iterable<? extends U>> mapper;

        FlatMapIntoIterable(Function<? super T, ? extends Iterable<? extends U>> mapper) {
            this.mapper = mapper;
        }

        @Override
        public Publisher<U> apply(T t) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T, U> Function<T, Publisher<U>> flatMapIntoIterable(final Function<? super T, ? extends Iterable<? extends U>> mapper) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> Supplier<ConnectableFlowable<T>> replaySupplier(final Flowable<T> parent) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> Supplier<ConnectableFlowable<T>> replaySupplier(final Flowable<T> parent, final int bufferSize, boolean eagerTruncate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> Supplier<ConnectableFlowable<T>> replaySupplier(final Flowable<T> parent, final int bufferSize, final long time, final TimeUnit unit, final Scheduler scheduler, boolean eagerTruncate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> Supplier<ConnectableFlowable<T>> replaySupplier(final Flowable<T> parent, final long time, final TimeUnit unit, final Scheduler scheduler, boolean eagerTruncate) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public enum RequestMax implements Consumer<Subscription> {

        INSTANCE;

        @Override
        public void accept(Subscription t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class ReplaySupplier<T> implements Supplier<ConnectableFlowable<T>> {

        final Flowable<T> parent;

        ReplaySupplier(Flowable<T> parent) {
            this.parent = parent;
        }

        @Override
        public ConnectableFlowable<T> get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class BufferedReplaySupplier<T> implements Supplier<ConnectableFlowable<T>> {

        final Flowable<T> parent;

        final int bufferSize;

        final boolean eagerTruncate;

        BufferedReplaySupplier(Flowable<T> parent, int bufferSize, boolean eagerTruncate) {
            this.parent = parent;
            this.bufferSize = bufferSize;
            this.eagerTruncate = eagerTruncate;
        }

        @Override
        public ConnectableFlowable<T> get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class BufferedTimedReplay<T> implements Supplier<ConnectableFlowable<T>> {

        final Flowable<T> parent;

        final int bufferSize;

        final long time;

        final TimeUnit unit;

        final Scheduler scheduler;

        final boolean eagerTruncate;

        BufferedTimedReplay(Flowable<T> parent, int bufferSize, long time, TimeUnit unit, Scheduler scheduler, boolean eagerTruncate) {
            this.parent = parent;
            this.bufferSize = bufferSize;
            this.time = time;
            this.unit = unit;
            this.scheduler = scheduler;
            this.eagerTruncate = eagerTruncate;
        }

        @Override
        public ConnectableFlowable<T> get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class TimedReplay<T> implements Supplier<ConnectableFlowable<T>> {

        private final Flowable<T> parent;

        private final long time;

        private final TimeUnit unit;

        private final Scheduler scheduler;

        final boolean eagerTruncate;

        TimedReplay(Flowable<T> parent, long time, TimeUnit unit, Scheduler scheduler, boolean eagerTruncate) {
            this.parent = parent;
            this.time = time;
            this.unit = unit;
            this.scheduler = scheduler;
            this.eagerTruncate = eagerTruncate;
        }

        @Override
        public ConnectableFlowable<T> get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
