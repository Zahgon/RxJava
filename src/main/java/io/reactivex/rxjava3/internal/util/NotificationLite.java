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

import java.io.Serializable;
import java.util.Objects;
import org.reactivestreams.*;
import io.reactivex.rxjava3.core.Observer;
import io.reactivex.rxjava3.disposables.Disposable;

/**
 * Lightweight notification handling utility class.
 */
public enum NotificationLite {

    COMPLETE;

    /**
     * Wraps a Throwable.
     */
    static final class ErrorNotification implements Serializable {

        private static final long serialVersionUID = -8759979445933046293L;

        final Throwable e;

        ErrorNotification(Throwable e) {
            this.e = e;
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public int hashCode() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }

        @Override
        public boolean equals(Object obj) {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    /**
     * Wraps a Subscription.
     */
    static final class SubscriptionNotification implements Serializable {

        private static final long serialVersionUID = -1322257508628817540L;

        final Subscription upstream;

        SubscriptionNotification(Subscription s) {
            this.upstream = s;
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    /**
     * Wraps a Disposable.
     */
    static final class DisposableNotification implements Serializable {

        private static final long serialVersionUID = -7482590109178395495L;

        final Disposable upstream;

        DisposableNotification(Disposable d) {
            this.upstream = d;
        }

        @Override
        public String toString() {
            throw new UnsupportedOperationException("STUB: not implemented");
        }
    }

    public static <T> Object next(T value) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Object complete() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Object error(Throwable e) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Object subscription(Subscription s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Object disposable(Disposable d) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isComplete(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isError(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isSubscription(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean isDisposable(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    public static <T> T getValue(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Throwable getError(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Subscription getSubscription(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static Disposable getDisposable(Object o) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    public static <T> boolean accept(Object o, Subscriber<? super T> s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    public static <T> boolean accept(Object o, Observer<? super T> observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    public static <T> boolean acceptFull(Object o, Subscriber<? super T> s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @SuppressWarnings("unchecked")
    public static <T> boolean acceptFull(Object o, Observer<? super T> observer) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public String toString() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
