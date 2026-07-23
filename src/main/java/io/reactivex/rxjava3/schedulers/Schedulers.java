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

import java.util.concurrent.*;
import io.reactivex.rxjava3.annotations.NonNull;
import io.reactivex.rxjava3.core.Scheduler;
import io.reactivex.rxjava3.functions.Supplier;
import io.reactivex.rxjava3.internal.schedulers.*;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;

/**
 * Static factory methods for returning standard {@link Scheduler} instances.
 * <p>
 * The initial and runtime values of the various scheduler types can be overridden via the
 * {@code RxJavaPlugins.setInit(scheduler name)SchedulerHandler()} and
 * {@code RxJavaPlugins.set(scheduler name)SchedulerHandler()} respectively.
 * Note that overriding any initial {@code Scheduler} via the {@link RxJavaPlugins}
 * has to happen before the {@code Schedulers} class is accessed.
 * <p>
 * <strong>Supported system properties ({@code System.getProperty()}):</strong>
 * <ul>
 * <li>{@code rx3.io-keep-alive-time} (long): sets the keep-alive time of the {@link #io()} {@code Scheduler} workers, default is {@link IoScheduler#KEEP_ALIVE_TIME_DEFAULT}</li>
 * <li>{@code rx3.io-priority} (int): sets the thread priority of the {@link #io()} {@code Scheduler}, default is {@link Thread#NORM_PRIORITY}</li>
 * <li>{@code rx3.io-scheduled-release} (boolean): {@code true} sets the worker release mode of the
 * {@link #io()} {@code Scheduler} to <em>scheduled</em>, default is {@code false} for <em>eager</em> mode.</li>
 * <li>{@code rx3.computation-threads} (int): sets the number of threads in the {@link #computation()} {@code Scheduler}, default is the number of available CPUs</li>
 * <li>{@code rx3.computation-priority} (int): sets the thread priority of the {@link #computation()} {@code Scheduler}, default is {@link Thread#NORM_PRIORITY}</li>
 * <li>{@code rx3.newthread-priority} (int): sets the thread priority of the {@link #newThread()} {@code Scheduler}, default is {@link Thread#NORM_PRIORITY}</li>
 * <li>{@code rx3.single-priority} (int): sets the thread priority of the {@link #single()} {@code Scheduler}, default is {@link Thread#NORM_PRIORITY}</li>
 * <li>{@code rx3.purge-enabled} (boolean): enables purging of all {@code Scheduler}'s backing thread pools, default is {@code true}</li>
 * <li>{@code rx3.scheduler.use-nanotime} (boolean): {@code true} instructs {@code Scheduler} to use {@link System#nanoTime()} for {@link Scheduler#now(TimeUnit)},
 * instead of default {@link System#currentTimeMillis()} ({@code false})</li>
 * </ul>
 */
public final class Schedulers {

    @NonNull
    static final Scheduler SINGLE;

    @NonNull
    static final Scheduler COMPUTATION;

    @NonNull
    static final Scheduler IO;

    @NonNull
    static final Scheduler TRAMPOLINE;

    @NonNull
    static final Scheduler NEW_THREAD;

    static final class SingleHolder {

        static final Scheduler DEFAULT = new SingleScheduler();
    }

    static final class ComputationHolder {

        static final Scheduler DEFAULT = new ComputationScheduler();
    }

    static final class IoHolder {

        static final Scheduler DEFAULT = new IoScheduler();
    }

    static final class NewThreadHolder {

        static final Scheduler DEFAULT = new NewThreadScheduler();
    }

    static {
        SINGLE = RxJavaPlugins.initSingleScheduler(new SingleTask());
        COMPUTATION = RxJavaPlugins.initComputationScheduler(new ComputationTask());
        IO = RxJavaPlugins.initIoScheduler(new IOTask());
        TRAMPOLINE = TrampolineScheduler.instance();
        NEW_THREAD = RxJavaPlugins.initNewThreadScheduler(new NewThreadTask());
    }

    /**
     * Utility class.
     */
    private Schedulers() {
        throw new IllegalStateException("No instances!");
    }

    @NonNull
    public static Scheduler computation() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static Scheduler io() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static Scheduler trampoline() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static Scheduler newThread() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static Scheduler single() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static Scheduler from(@NonNull Executor executor) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static Scheduler from(@NonNull Executor executor, boolean interruptibleWorker) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @NonNull
    public static Scheduler from(@NonNull Executor executor, boolean interruptibleWorker, boolean fair) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void shutdown() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void start() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class IOTask implements Supplier<Scheduler> {

        @Override
        public Scheduler get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class NewThreadTask implements Supplier<Scheduler> {

        @Override
        public Scheduler get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class SingleTask implements Supplier<Scheduler> {

        @Override
        public Scheduler get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class ComputationTask implements Supplier<Scheduler> {

        @Override
        public Scheduler get() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
