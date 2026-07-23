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
package io.reactivex.rxjava3.internal.disposables;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import io.reactivex.rxjava3.disposables.Disposable;
import io.reactivex.rxjava3.exceptions.ProtocolViolationException;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;

/**
 * Utility methods for working with Disposables atomically.
 */
public enum DisposableHelper implements Disposable {

    /**
     * The singleton instance representing a terminal, disposed state, don't leak it.
     */
    DISPOSED;

    public static boolean isDisposed(Disposable d) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean set(AtomicReference<Disposable> field, Disposable d) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean setOnce(AtomicReference<Disposable> field, Disposable d) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean replace(AtomicReference<Disposable> field, Disposable d) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean dispose(AtomicReference<Disposable> field) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean validate(Disposable current, Disposable next) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void reportDisposableSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean trySet(AtomicReference<Disposable> field, Disposable d) {
        throw new UnsupportedOperationException("STUB: not implemented");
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
