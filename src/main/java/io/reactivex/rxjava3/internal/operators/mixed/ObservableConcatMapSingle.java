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
package io.reactivex.rxjava3.internal.operators.mixed;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import io.reactivex.rxjava3.core.*;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.exceptions.Exceptions;
import io.reactivex.rxjava3.functions.Function;
import io.reactivex.rxjava3.internal.disposables.DisposableHelper;
import io.reactivex.rxjava3.internal.util.*;
import io.reactivex.rxjava3.operators.SimpleQueue;

/**
 * Maps each upstream item into a {@link SingleSource}, subscribes to them one after the other terminates
 * and relays their success values, optionally delaying any errors till the main and inner sources
 * terminate.
 * <p>History: 2.1.11 - experimental
 * @param <T> the upstream element type
 * @param <R> the output element type
 * @since 2.2
 */
public final class ObservableConcatMapSingle<T, R> extends Observable<R> {

    final ObservableSource<T> source;

    final Function<? super T, ? extends SingleSource<? extends R>> mapper;

    final ErrorMode errorMode;

    final int prefetch;

    public ObservableConcatMapSingle(ObservableSource<T> source, Function<? super T, ? extends SingleSource<? extends R>> mapper, ErrorMode errorMode, int prefetch) {
        this.source = source;
        this.mapper = mapper;
        this.errorMode = errorMode;
        this.prefetch = prefetch;
    }

    @Override
    protected void subscribeActual(Observer<? super R> observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class ConcatMapSingleMainObserver<T, R> extends ConcatMapXMainObserver<T> {

        private static final long serialVersionUID = -9140123220065488293L;

        final Observer<? super R> downstream;

        final Function<? super T, ? extends SingleSource<? extends R>> mapper;

        final ConcatMapSingleObserver<R> inner;

        R item;

        volatile int state;

        /**
         * No inner SingleSource is running.
         */
        static final int STATE_INACTIVE = 0;

        /**
         * An inner SingleSource is running but there are no results yet.
         */
        static final int STATE_ACTIVE = 1;

        /**
         * The inner SingleSource succeeded with a value in {@link #item}.
         */
        static final int STATE_RESULT_VALUE = 2;

        ConcatMapSingleMainObserver(Observer<? super R> downstream, Function<? super T, ? extends SingleSource<? extends R>> mapper, int prefetch, ErrorMode errorMode) {
            super(prefetch, errorMode);
            this.downstream = downstream;
            this.mapper = mapper;
            this.inner = new ConcatMapSingleObserver<>(this);
        }

        void innerSuccess(R item) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        void innerError(Throwable ex) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        void disposeInner() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        void onSubscribeDownstream() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        void clearValue() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        void drain() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        static final class ConcatMapSingleObserver<R> extends AtomicReference<Disposable> implements SingleObserver<R> {

            private static final long serialVersionUID = -3051469169682093892L;

            final ConcatMapSingleMainObserver<?, R> parent;

            ConcatMapSingleObserver(ConcatMapSingleMainObserver<?, R> parent) {
                this.parent = parent;
            }

            @Override
            public void onSubscribe(Disposable d) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void onSuccess(R t) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            @Override
            public void onError(Throwable e) {
                throw new UnsupportedOperationException("STUB: not implemented");
            }

            void dispose() {
                throw new UnsupportedOperationException("STUB: not implemented");
            }
        }
    }
}
