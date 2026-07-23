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
package io.reactivex.rxjava3.internal.util;

import java.util.concurrent.atomic.AtomicReference;
import org.reactivestreams.Subscriber;
import io.reactivex.rxjava3.core.*;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;

/**
 * Atomic container for Throwables including combining and having a
 * terminal state via ExceptionHelper.
 * <p>
 * Watch out for the leaked AtomicReference methods!
 */
public final class AtomicThrowable extends AtomicReference<Throwable> {

    private static final long serialVersionUID = 3949248817947090603L;

    public boolean tryAddThrowable(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean tryAddThrowableOrReport(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public Throwable terminate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public boolean isTerminated() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void tryTerminateAndReport() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void tryTerminateConsumer(Subscriber<?> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void tryTerminateConsumer(Observer<?> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void tryTerminateConsumer(MaybeObserver<?> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void tryTerminateConsumer(SingleObserver<?> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void tryTerminateConsumer(CompletableObserver consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public void tryTerminateConsumer(Emitter<?> consumer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
