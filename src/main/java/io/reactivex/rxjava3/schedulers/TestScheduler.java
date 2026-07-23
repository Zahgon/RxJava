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
package io.reactivex.rxjava3.schedulers;

import java.util.Queue;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import io.reactivex.rxjava3.annotations.*;
import io.reactivex.rxjava3.core.Scheduler;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.internal.disposables.EmptyDisposable;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;

/**
 * A special, non thread-safe scheduler for testing operators that require
 * a scheduler without introducing real concurrency and allows manually advancing
 * a virtual time.
 * <p>
 * By default, the tasks submitted via the various {@code schedule} methods are not
 * wrapped by the {@link RxJavaPlugins#onSchedule(Runnable)} hook. To enable this behavior,
 * create a {@code TestScheduler} via {@link #TestScheduler(boolean)} or {@link #TestScheduler(long, TimeUnit, boolean)}.
 */
public final class TestScheduler extends Scheduler {

    /**
     * The ordered queue for the runnable tasks.
     */
    final Queue<TimedRunnable> queue = new PriorityBlockingQueue<>(11);

    /**
     * Use the {@link RxJavaPlugins#onSchedule(Runnable)} hook when scheduling tasks.
     */
    final boolean useOnScheduleHook;

    /**
     * The per-scheduler global order counter.
     */
    long counter;

    // Storing time in nanoseconds internally.
    volatile long time;

    /**
     * Creates a new TestScheduler with initial virtual time of zero.
     */
    public TestScheduler() {
        this(false);
    }

    /**
     * Creates a new TestScheduler with the option to use the
     * {@link RxJavaPlugins#onSchedule(Runnable)} hook when scheduling tasks.
     * <p>History: 3.0.10 - experimental
     * @param useOnScheduleHook if {@code true}, the tasks submitted to this
     *                          TestScheduler is wrapped via the
     *                          {@link RxJavaPlugins#onSchedule(Runnable)} hook
     * @since 3.1.0
     */
    public TestScheduler(boolean useOnScheduleHook) {
        this.useOnScheduleHook = useOnScheduleHook;
    }

    /**
     * Creates a new TestScheduler with the specified initial virtual time.
     *
     * @param delayTime
     *          the point in time to move the Scheduler's clock to
     * @param unit
     *          the units of time that {@code delayTime} is expressed in
     */
    public TestScheduler(long delayTime, TimeUnit unit) {
        this(delayTime, unit, false);
    }

    /**
     * Creates a new TestScheduler with the specified initial virtual time
     * and with the option to use the
     * {@link RxJavaPlugins#onSchedule(Runnable)} hook when scheduling tasks.
     * <p>History: 3.0.10 - experimental
     * @param delayTime
     *          the point in time to move the Scheduler's clock to
     * @param unit
     *          the units of time that {@code delayTime} is expressed in
     * @param useOnScheduleHook if {@code true}, the tasks submitted to this
     *                          TestScheduler is wrapped via the
     *                          {@link RxJavaPlugins#onSchedule(Runnable)} hook
     * @since 3.1.0
     */
    public TestScheduler(long delayTime, TimeUnit unit, boolean useOnScheduleHook) {
        time = unit.toNanos(delayTime);
        this.useOnScheduleHook = useOnScheduleHook;
    }

    static final class TimedRunnable implements Comparable<TimedRunnable> {

        final long time;

        final Runnable run;

        final TestWorker scheduler;

        // for differentiating tasks at same time
        final long count;

        TimedRunnable(TestWorker scheduler, long time, Runnable run, long count) {
            this.time = time;
            this.run = run;
            this.scheduler = scheduler;
            this.count = count;
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int compareTo(TimedRunnable o) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    @Override
    public long now(@NonNull TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void advanceTimeBy(long delayTime, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void advanceTimeTo(long delayTime, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void triggerActions() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    private void triggerActions(long targetTimeInNanoseconds) {
        for (; ; ) {
            TimedRunnable current = queue.peek();
            if (current == null || current.time > targetTimeInNanoseconds) {
                break;
            }
            // if scheduled time is 0 (immediate) use current virtual time
            time = current.time == 0 ? time : current.time;
            queue.remove(current);
            // Only execute if not unsubscribed
            if (!current.scheduler.disposed) {
                current.run.run();
            }
        }
        time = targetTimeInNanoseconds;
    }

    @NonNull
    @Override
    public Worker createWorker() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    final class TestWorker extends Worker {

        volatile boolean disposed;

        @Override
        public void dispose() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public boolean isDisposed() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @NonNull
        @Override
        public Disposable schedule(@NonNull Runnable run, long delayTime, @NonNull TimeUnit unit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @NonNull
        @Override
        public Disposable schedule(@NonNull Runnable run) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public long now(@NonNull TimeUnit unit) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        final class QueueRemove extends AtomicReference<TimedRunnable> implements Disposable {

            private static final long serialVersionUID = -7874968252110604360L;

            QueueRemove(TimedRunnable timedAction) {
                this.lazySet(timedAction);
            }

            @Override
            public void dispose() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public boolean isDisposed() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }
    }
}
