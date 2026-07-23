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
/*
 * The code was inspired by the similarly named JCTools class:
 * https://github.com/JCTools/JCTools/blob/master/jctools-core/src/main/java/org/jctools/queues/atomic
 */
package io.reactivex.rxjava3.internal.queue;

import java.util.concurrent.atomic.AtomicReference;
import io.reactivex.rxjava3.annotations.Nullable;
import io.reactivex.rxjava3.operators.SimplePlainQueue;

/**
 * A multi-producer single consumer unbounded queue.
 * @param <T> the contained value type
 */
public final class MpscLinkedQueue<T> implements SimplePlainQueue<T> {

    private final AtomicReference<LinkedQueueNode<T>> producerNode;

    private final AtomicReference<LinkedQueueNode<T>> consumerNode;

    public MpscLinkedQueue() {
        producerNode = new AtomicReference<>();
        consumerNode = new AtomicReference<>();
        LinkedQueueNode<T> node = new LinkedQueueNode<>();
        spConsumerNode(node);
        // this ensures correct construction: StoreLoad
        xchgProducerNode(node);
    }

    @Override
    public boolean offer(final T e) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Nullable
    @Override
    public T poll() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean offer(T v1, T v2) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void clear() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    LinkedQueueNode<T> lvProducerNode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    LinkedQueueNode<T> xchgProducerNode(LinkedQueueNode<T> node) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    LinkedQueueNode<T> lvConsumerNode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    LinkedQueueNode<T> lpConsumerNode() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    void spConsumerNode(LinkedQueueNode<T> node) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public boolean isEmpty() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class LinkedQueueNode<E> extends AtomicReference<LinkedQueueNode<E>> {

        private static final long serialVersionUID = 2404266111789071508L;

        private E value;

        LinkedQueueNode() {
        }

        LinkedQueueNode(E val) {
            spValue(val);
        }

        public E getAndNullValue() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public E lpValue() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void spValue(E newValue) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public void soNext(LinkedQueueNode<E> n) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        public LinkedQueueNode<E> lvNext() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
