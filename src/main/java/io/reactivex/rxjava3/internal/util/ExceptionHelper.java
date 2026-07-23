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

import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import io.reactivex.rxjava3.exceptions.CompositeException;

/**
 * Terminal atomics for Throwable containers.
 */
public final class ExceptionHelper {

    /**
     * Utility class.
     */
    private ExceptionHelper() {
        throw new IllegalStateException("No instances!");
    }

    public static RuntimeException wrapOrThrow(Throwable error) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    /**
     * A singleton instance of a Throwable indicating a terminal state for exceptions,
     * don't leak this.
     */
    public static final Throwable TERMINATED = new Termination();

    public static boolean addThrowable(AtomicReference<Throwable> field, Throwable exception) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Throwable terminate(AtomicReference<Throwable> field) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static List<Throwable> flatten(Throwable t) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    public static <E extends Throwable> Exception throwIfThrowable(Throwable e) throws E {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static String timeoutMessage(long timeout, TimeUnit unit) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class Termination extends Throwable {

        private static final long serialVersionUID = -4649703670690200604L;

        Termination() {
            super("No further exceptions");
        }

        @Override
        public Throwable fillInStackTrace() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static String nullWarning(String prefix) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static NullPointerException createNullPointerException(String prefix) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static <T> T nullCheck(T value, String prefix) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
