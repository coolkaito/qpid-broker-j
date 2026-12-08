/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.qpid.test.utils;

import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.LifecycleMethodExecutionExceptionHandler;
import org.junit.jupiter.api.extension.TestExecutionExceptionHandler;
import org.junit.jupiter.api.extension.TestWatcher;

/** Records test and user lifecycle failures before cleanup, without replacing the original exception. */
public interface TestFailureHandler extends TestExecutionExceptionHandler, LifecycleMethodExecutionExceptionHandler,
        TestWatcher
{
    void recordFailure(final ExtensionContext context, final Throwable failure);

    @Override
    default void testFailed(final ExtensionContext context, final Throwable cause)
    {
        recordFailure(context, cause);
    }

    @Override
    default void handleTestExecutionException(final ExtensionContext context, final Throwable throwable)
            throws Throwable
    {
        recordAndRethrow(context, throwable);
    }

    @Override
    default void handleBeforeAllMethodExecutionException(final ExtensionContext context, final Throwable throwable)
            throws Throwable
    {
        recordAndRethrow(context, throwable);
    }

    @Override
    default void handleBeforeEachMethodExecutionException(final ExtensionContext context, final Throwable throwable)
            throws Throwable
    {
        recordAndRethrow(context, throwable);
    }

    @Override
    default void handleAfterEachMethodExecutionException(final ExtensionContext context, final Throwable throwable)
            throws Throwable
    {
        recordAndRethrow(context, throwable);
    }

    @Override
    default void handleAfterAllMethodExecutionException(final ExtensionContext context, final Throwable throwable)
            throws Throwable
    {
        recordAndRethrow(context, throwable);
    }

    private void recordAndRethrow(final ExtensionContext context, final Throwable throwable) throws Throwable
    {
        recordFailure(context, throwable);
        throw throwable;
    }
}
