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

import io.reactivex.rxjava3.functions.BiPredicate;
import java.util.Objects;

/**
 * Utility methods containing the backport of Java 7's Objects utility class.
 * <p>Named as such to avoid clash with java.util.Objects.
 */
public final class ObjectHelper {

    /**
     * Utility class.
     */
    private ObjectHelper() {
        throw new IllegalStateException("No instances!");
    }

    static final BiPredicate<Object, Object> EQUALS = new BiObjectPredicate();

    @SuppressWarnings("unchecked")
    public static <T> BiPredicate<T, T> equalsPredicate() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static int verifyPositive(int value, String paramName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static long verifyPositive(long value, String paramName) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    static final class BiObjectPredicate implements BiPredicate<Object, Object> {

        @Override
        public boolean test(Object o1, Object o2) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }
}
