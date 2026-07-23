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
package io.reactivex.rxjava3.internal.subscriptions;

import java.util.Objects;
import java.util.concurrent.atomic.*;
import org.reactivestreams.Subscription;
import io.reactivex.rxjava3.exceptions.ProtocolViolationException;
import io.reactivex.rxjava3.internal.util.BackpressureHelper;
import io.reactivex.rxjava3.plugins.RxJavaPlugins;

/**
 * Utility methods to validate Subscriptions in the various onSubscribe calls.
 */
public enum SubscriptionHelper implements Subscription {

    /**
     * Represents a cancelled Subscription.
     * <p>Don't leak this instance!
     */
    CANCELLED;

    @Override
    public void request(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    @Override
    public void cancel() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean validate(Subscription current, Subscription next) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void reportSubscriptionSet() {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean validate(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void reportMoreProduced(long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean set(AtomicReference<Subscription> field, Subscription s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean setOnce(AtomicReference<Subscription> field, Subscription s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean replace(AtomicReference<Subscription> field, Subscription s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean cancel(AtomicReference<Subscription> field) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean deferredSetOnce(AtomicReference<Subscription> field, AtomicLong requested, Subscription s) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static void deferredRequest(AtomicReference<Subscription> field, AtomicLong requested, long n) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }

    public static boolean setOnce(AtomicReference<Subscription> field, Subscription s, long request) {
        throw new UnsupportedOperationException("STUB: not implemented");
    }
}
