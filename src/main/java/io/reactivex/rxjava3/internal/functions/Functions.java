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
package io.reactivex.rxjava3.internal.functions;

import java.util.*;
import java.util.concurrent.*;
import org.reactivestreams.Subscription;
import io.reactivex.rxjava3.annotations.NonNull;
import io.reactivex.rxjava3.core.*;
import io.reactivex.rxjava3.exceptions.OnErrorNotImplementedException;
import io.reactivex.rxjava3.functions.*;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;
import io.reactivex.rxjava3.schedulers.Timed;

/**
 * Utility methods to convert the BiFunction, Function3..Function9 instances to Function of Object array.
 */
public final class Functions {

    /**
     * Utility class.
     */
    private Functions() {
        throw new IllegalStateException("No instances!");
    }

    @NonNull
    public static <T1, T2, R> Function<Object[], R> toFunction(@NonNull BiFunction<? super T1, ? super T2, ? extends R> f) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static <T1, T2, T3, R> Function<Object[], R> toFunction(@NonNull Function3<T1, T2, T3, R> f) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static <T1, T2, T3, T4, R> Function<Object[], R> toFunction(@NonNull Function4<T1, T2, T3, T4, R> f) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static <T1, T2, T3, T4, T5, R> Function<Object[], R> toFunction(@NonNull Function5<T1, T2, T3, T4, T5, R> f) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static <T1, T2, T3, T4, T5, T6, R> Function<Object[], R> toFunction(@NonNull Function6<T1, T2, T3, T4, T5, T6, R> f) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static <T1, T2, T3, T4, T5, T6, T7, R> Function<Object[], R> toFunction(@NonNull Function7<T1, T2, T3, T4, T5, T6, T7, R> f) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static <T1, T2, T3, T4, T5, T6, T7, T8, R> Function<Object[], R> toFunction(@NonNull Function8<T1, T2, T3, T4, T5, T6, T7, T8, R> f) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static <T1, T2, T3, T4, T5, T6, T7, T8, T9, R> Function<Object[], R> toFunction(@NonNull Function9<T1, T2, T3, T4, T5, T6, T7, T8, T9, R> f) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * A singleton identity function.
     */
    static final Function<Object, Object> IDENTITY = new Identity();

    @SuppressWarnings("unchecked")
    @NonNull
    public static <T> Function<T, T> identity() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static final Runnable EMPTY_RUNNABLE = new EmptyRunnable();

    public static final Action EMPTY_ACTION = new EmptyAction();

    static final Consumer<Object> EMPTY_CONSUMER = new EmptyConsumer();

    @SuppressWarnings("unchecked")
    public static <T> Consumer<T> emptyConsumer() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static final Consumer<Throwable> ERROR_CONSUMER = new ErrorConsumer();

    /**
     * Wraps the consumed Throwable into an OnErrorNotImplementedException and
     * signals it to the plugin error handler.
     */
    public static final Consumer<Throwable> ON_ERROR_MISSING = new OnErrorMissingConsumer();

    public static final LongConsumer EMPTY_LONG_CONSUMER = new EmptyLongConsumer();

    static final Predicate<Object> ALWAYS_TRUE = new TruePredicate();

    static final Predicate<Object> ALWAYS_FALSE = new FalsePredicate();

    static final Supplier<Object> NULL_SUPPLIER = new NullProvider();

    @SuppressWarnings("unchecked")
    @NonNull
    public static <T> Predicate<T> alwaysTrue() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    @NonNull
    public static <T> Predicate<T> alwaysFalse() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    @NonNull
    public static <T> Supplier<T> nullSupplier() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class FutureAction implements Action {

        final Future<?> future;

        FutureAction(Future<?> future) {
            this.future = future;
        }

        @Override
        public void run() throws Exception {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @NonNull
    public static Action futureAction(@NonNull Future<?> future) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class JustValue<T, U> implements Callable<U>, Supplier<U>, Function<T, U> {

        final U value;

        JustValue(U value) {
            this.value = value;
        }

        @Override
        public U call() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public U apply(T t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public U get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @NonNull
    public static <T> Callable<T> justCallable(@NonNull T value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static <T> Supplier<T> justSupplier(@NonNull T value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static <T, U> Function<T, U> justFunction(@NonNull U value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class CastToClass<T, U> implements Function<T, U> {

        final Class<U> clazz;

        CastToClass(Class<U> clazz) {
            this.clazz = clazz;
        }

        @Override
        public U apply(T t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @NonNull
    public static <T, U> Function<T, U> castFunction(@NonNull Class<U> target) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class ArrayListCapacityCallable<T> implements Supplier<List<T>> {

        final int capacity;

        ArrayListCapacityCallable(int capacity) {
            this.capacity = capacity;
        }

        @Override
        public List<T> get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T> Supplier<List<T>> createArrayList(int capacity) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class EqualsPredicate<T> implements Predicate<T> {

        final T value;

        EqualsPredicate(T value) {
            this.value = value;
        }

        @Override
        public boolean test(T t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T> Predicate<T> equalsWith(T value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    enum HashSetSupplier implements Supplier<Set<Object>> {

        INSTANCE;

        @Override
        public Set<Object> get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @SuppressWarnings({ "rawtypes", "unchecked" })
    public static <T> Supplier<Set<T>> createHashSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class NotificationOnNext<T> implements Consumer<T> {

        final Consumer<? super Notification<T>> onNotification;

        NotificationOnNext(Consumer<? super Notification<T>> onNotification) {
            this.onNotification = onNotification;
        }

        @Override
        public void accept(T v) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class NotificationOnError<T> implements Consumer<Throwable> {

        final Consumer<? super Notification<T>> onNotification;

        NotificationOnError(Consumer<? super Notification<T>> onNotification) {
            this.onNotification = onNotification;
        }

        @Override
        public void accept(Throwable v) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class NotificationOnComplete<T> implements Action {

        final Consumer<? super Notification<T>> onNotification;

        NotificationOnComplete(Consumer<? super Notification<T>> onNotification) {
            this.onNotification = onNotification;
        }

        @Override
        public void run() throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T> Consumer<T> notificationOnNext(Consumer<? super Notification<T>> onNotification) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> Consumer<Throwable> notificationOnError(Consumer<? super Notification<T>> onNotification) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> Action notificationOnComplete(Consumer<? super Notification<T>> onNotification) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class ActionConsumer<T> implements Consumer<T> {

        final Action action;

        ActionConsumer(Action action) {
            this.action = action;
        }

        @Override
        public void accept(T t) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T> Consumer<T> actionConsumer(Action action) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class ClassFilter<T, U> implements Predicate<T> {

        final Class<U> clazz;

        ClassFilter(Class<U> clazz) {
            this.clazz = clazz;
        }

        @Override
        public boolean test(T t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T, U> Predicate<T> isInstanceOf(Class<U> clazz) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class BooleanSupplierPredicateReverse<T> implements Predicate<T> {

        final BooleanSupplier supplier;

        BooleanSupplierPredicateReverse(BooleanSupplier supplier) {
            this.supplier = supplier;
        }

        @Override
        public boolean test(T t) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T> Predicate<T> predicateReverseFor(BooleanSupplier supplier) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class TimestampFunction<T> implements Function<T, Timed<T>> {

        final TimeUnit unit;

        final Scheduler scheduler;

        TimestampFunction(TimeUnit unit, Scheduler scheduler) {
            this.unit = unit;
            this.scheduler = scheduler;
        }

        @Override
        public Timed<T> apply(T t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T> Function<T, Timed<T>> timestampWith(TimeUnit unit, Scheduler scheduler) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class ToMapKeySelector<K, T> implements BiConsumer<Map<K, T>, T> {

        private final Function<? super T, ? extends K> keySelector;

        ToMapKeySelector(Function<? super T, ? extends K> keySelector) {
            this.keySelector = keySelector;
        }

        @Override
        public void accept(Map<K, T> m, T t) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T, K> BiConsumer<Map<K, T>, T> toMapKeySelector(final Function<? super T, ? extends K> keySelector) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class ToMapKeyValueSelector<K, V, T> implements BiConsumer<Map<K, V>, T> {

        private final Function<? super T, ? extends V> valueSelector;

        private final Function<? super T, ? extends K> keySelector;

        ToMapKeyValueSelector(Function<? super T, ? extends V> valueSelector, Function<? super T, ? extends K> keySelector) {
            this.valueSelector = valueSelector;
            this.keySelector = keySelector;
        }

        @Override
        public void accept(Map<K, V> m, T t) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T, K, V> BiConsumer<Map<K, V>, T> toMapKeyValueSelector(final Function<? super T, ? extends K> keySelector, final Function<? super T, ? extends V> valueSelector) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class ToMultimapKeyValueSelector<K, V, T> implements BiConsumer<Map<K, Collection<V>>, T> {

        private final Function<? super K, ? extends Collection<? super V>> collectionFactory;

        private final Function<? super T, ? extends V> valueSelector;

        private final Function<? super T, ? extends K> keySelector;

        ToMultimapKeyValueSelector(Function<? super K, ? extends Collection<? super V>> collectionFactory, Function<? super T, ? extends V> valueSelector, Function<? super T, ? extends K> keySelector) {
            this.collectionFactory = collectionFactory;
            this.valueSelector = valueSelector;
            this.keySelector = keySelector;
        }

        @SuppressWarnings("unchecked")
        @Override
        public void accept(Map<K, Collection<V>> m, T t) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T, K, V> BiConsumer<Map<K, Collection<V>>, T> toMultimapKeyValueSelector(final Function<? super T, ? extends K> keySelector, final Function<? super T, ? extends V> valueSelector, final Function<? super K, ? extends Collection<? super V>> collectionFactory) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    enum NaturalComparator implements Comparator<Object> {

        INSTANCE;

        @SuppressWarnings("unchecked")
        @Override
        public int compare(Object o1, Object o2) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @SuppressWarnings("unchecked")
    public static <T> Comparator<T> naturalComparator() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class ListSorter<T> implements Function<List<T>, List<T>> {

        final Comparator<? super T> comparator;

        ListSorter(Comparator<? super T> comparator) {
            this.comparator = comparator;
        }

        @Override
        public List<T> apply(List<T> v) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T> Function<List<T>, List<T>> listSorter(final Comparator<? super T> comparator) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static final Consumer<Subscription> REQUEST_MAX = new MaxRequestSubscription();

    static final class Array2Func<T1, T2, R> implements Function<Object[], R> {

        final BiFunction<? super T1, ? super T2, ? extends R> f;

        Array2Func(BiFunction<? super T1, ? super T2, ? extends R> f) {
            this.f = f;
        }

        @SuppressWarnings("unchecked")
        @Override
        public R apply(Object[] a) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class Array3Func<T1, T2, T3, R> implements Function<Object[], R> {

        final Function3<T1, T2, T3, R> f;

        Array3Func(Function3<T1, T2, T3, R> f) {
            this.f = f;
        }

        @SuppressWarnings("unchecked")
        @Override
        public R apply(Object[] a) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class Array4Func<T1, T2, T3, T4, R> implements Function<Object[], R> {

        final Function4<T1, T2, T3, T4, R> f;

        Array4Func(Function4<T1, T2, T3, T4, R> f) {
            this.f = f;
        }

        @SuppressWarnings("unchecked")
        @Override
        public R apply(Object[] a) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class Array5Func<T1, T2, T3, T4, T5, R> implements Function<Object[], R> {

        private final Function5<T1, T2, T3, T4, T5, R> f;

        Array5Func(Function5<T1, T2, T3, T4, T5, R> f) {
            this.f = f;
        }

        @SuppressWarnings("unchecked")
        @Override
        public R apply(Object[] a) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class Array6Func<T1, T2, T3, T4, T5, T6, R> implements Function<Object[], R> {

        final Function6<T1, T2, T3, T4, T5, T6, R> f;

        Array6Func(Function6<T1, T2, T3, T4, T5, T6, R> f) {
            this.f = f;
        }

        @SuppressWarnings("unchecked")
        @Override
        public R apply(Object[] a) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class Array7Func<T1, T2, T3, T4, T5, T6, T7, R> implements Function<Object[], R> {

        final Function7<T1, T2, T3, T4, T5, T6, T7, R> f;

        Array7Func(Function7<T1, T2, T3, T4, T5, T6, T7, R> f) {
            this.f = f;
        }

        @SuppressWarnings("unchecked")
        @Override
        public R apply(Object[] a) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class Array8Func<T1, T2, T3, T4, T5, T6, T7, T8, R> implements Function<Object[], R> {

        final Function8<T1, T2, T3, T4, T5, T6, T7, T8, R> f;

        Array8Func(Function8<T1, T2, T3, T4, T5, T6, T7, T8, R> f) {
            this.f = f;
        }

        @SuppressWarnings("unchecked")
        @Override
        public R apply(Object[] a) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class Array9Func<T1, T2, T3, T4, T5, T6, T7, T8, T9, R> implements Function<Object[], R> {

        final Function9<T1, T2, T3, T4, T5, T6, T7, T8, T9, R> f;

        Array9Func(Function9<T1, T2, T3, T4, T5, T6, T7, T8, T9, R> f) {
            this.f = f;
        }

        @SuppressWarnings("unchecked")
        @Override
        public R apply(Object[] a) throws Throwable {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class Identity implements Function<Object, Object> {

        @Override
        public Object apply(Object v) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class EmptyRunnable implements Runnable {

        @Override
        public void run() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class EmptyAction implements Action {

        @Override
        public void run() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class EmptyConsumer implements Consumer<Object> {

        @Override
        public void accept(Object v) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class ErrorConsumer implements Consumer<Throwable> {

        @Override
        public void accept(Throwable error) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class OnErrorMissingConsumer implements Consumer<Throwable> {

        @Override
        public void accept(Throwable error) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class EmptyLongConsumer implements LongConsumer {

        @Override
        public void accept(long v) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class TruePredicate implements Predicate<Object> {

        @Override
        public boolean test(Object o) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class FalsePredicate implements Predicate<Object> {

        @Override
        public boolean test(Object o) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class NullProvider implements Supplier<Object> {

        @Override
        public Object get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class MaxRequestSubscription implements Consumer<Subscription> {

        @Override
        public void accept(Subscription t) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @SuppressWarnings("unchecked")
    public static <T> Consumer<T> boundedConsumer(int bufferSize) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static class BoundedConsumer implements Consumer<Subscription> {

        final int bufferSize;

        BoundedConsumer(int bufferSize) {
            this.bufferSize = bufferSize;
        }

        @Override
        public void accept(Subscription s) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
