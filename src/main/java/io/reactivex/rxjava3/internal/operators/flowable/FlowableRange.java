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

import org.reactivestreams.Subscriber;
import io.reactivex.rxjava3.annotations.Nullable;
import io.reactivex.rxjava3.core.Flowable;
import io.reactivex.rxjava3.internal.subscriptions.*;
import io.reactivex.rxjava3.internal.util.BackpressureHelper;
import io.reactivex.rxjava3.operators.ConditionalSubscriber;

/**
 * Emits a range of integer values.
 */
public final class FlowableRange extends Flowable<Integer> {

    final int start;

    final int end;

    public FlowableRange(int start, int count) {
        this.start = start;
        this.end = start + count;
    }

    @Override
    public void subscribeActual(Subscriber<? super Integer> s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    abstract static class BaseRangeSubscription extends BasicQueueSubscription<Integer> {

        private static final long serialVersionUID = -2252972430506210021L;

        final int end;

        int index;

        volatile boolean cancelled;

        BaseRangeSubscription(int index, int end) {
            this.index = index;
            this.end = end;
        }

        @Override
        public final int requestFusion(int mode) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Nullable
        @Override
        public final Integer poll() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public final boolean isEmpty() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public final void clear() {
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

        abstract void fastPath();

        abstract void slowPath(long r);
    }

    static final class RangeSubscription extends BaseRangeSubscription {

        private static final long serialVersionUID = 2587302975077663557L;

        final Subscriber<? super Integer> downstream;

        RangeSubscription(Subscriber<? super Integer> actual, int index, int end) {
            super(index, end);
            this.downstream = actual;
        }

        @Override
        void fastPath() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        void slowPath(long r) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    static final class RangeConditionalSubscription extends BaseRangeSubscription {

        private static final long serialVersionUID = 2587302975077663557L;

        final ConditionalSubscriber<? super Integer> downstream;

        RangeConditionalSubscription(ConditionalSubscriber<? super Integer> actual, int index, int end) {
            super(index, end);
            this.downstream = actual;
        }

        @Override
        void fastPath() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        void slowPath(long r) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
