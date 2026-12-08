/*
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
 */
package org.apache.qpid.tests.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import org.apache.qpid.test.utils.ClassScopedTestDirectory;
import org.apache.qpid.test.utils.UnitTestBase;

class BrokerClassResourcesTest extends UnitTestBase
{
    @RegisterExtension
    static final ClassScopedTestDirectory DIRECTORIES = new ClassScopedTestDirectory();

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRuntimePhaseDefersDeletionAndAllowsLateRetention(final boolean retain) throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "true");
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        final OwnedFile fixture = createOwner(admin, "staged");
        assertThrows(IllegalStateException.class, fixture.owner()::finishArtifacts);
        fixture.owner().closeRuntime();
        fixture.owner().closeRuntime();
        assertEquals("original", Files.readString(fixture.data()));
        if (retain)
        {
            fixture.owner().retain();
        }
        fixture.owner().finishArtifacts();
        fixture.owner().finishArtifacts();
        fixture.owner().close();
        assertEquals(retain, Files.exists(fixture.data()));
        verify(admin).afterTestClass(getClass());
    }

    @ParameterizedTest
    @ValueSource(strings = {"success", "failure", "retention", "twoFailures"})
    void testGroupWaitsForEveryRuntimeBeforeFinalizingAnyFiles(final String outcome) throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "true");
        final BrokerAdmin firstAdmin = mock(CALLS_REAL_METHODS);
        final BrokerAdmin secondAdmin = mock(CALLS_REAL_METHODS);
        final OwnedFile first = createOwner(firstAdmin, "first");
        final OwnedFile second = createOwner(secondAdmin, "second");
        final RuntimeException firstFailure = new IllegalStateException("First shutdown failure");
        final RuntimeException secondFailure = new IllegalStateException("Second shutdown failure");
        final CountDownLatch firstFinished = new CountDownLatch(1);
        first.owner().restoreAfterShutdown(firstFinished::countDown);
        if ("twoFailures".equals(outcome))
        {
            doThrow(firstFailure).when(firstAdmin).afterTestClass(getClass());
        }
        doAnswer(invocation ->
        {
            assertTrue(firstFinished.await(5, TimeUnit.SECONDS));
            assertTrue(Files.exists(first.data()), "A peer's files must survive until this shutdown finishes");
            if ("failure".equals(outcome) || "twoFailures".equals(outcome))
            {
                throw secondFailure;
            }
            if ("retention".equals(outcome))
            {
                second.owner().retain();
            }
            return null;
        }).when(secondAdmin).afterTestClass(getClass());
        final ExecutorService executor = Executors.newFixedThreadPool(2);
        try
        {
            final Runnable cleanup = () -> BrokerClassResources.closeAll(
                    List.of(first.owner(), second.owner()), executor, Duration.ofSeconds(5));
            if ("failure".equals(outcome) || "twoFailures".equals(outcome))
            {
                final RuntimeException failure = assertThrows(IllegalStateException.class, cleanup::run);
                assertSame("failure".equals(outcome) ? secondFailure : firstFailure, failure);
                if ("twoFailures".equals(outcome))
                {
                    assertEquals(List.of(secondFailure), List.of(failure.getSuppressed()));
                }
            }
            else
            {
                cleanup.run();
            }
            assertEquals(!"success".equals(outcome), Files.exists(first.data()));
            assertEquals(!"success".equals(outcome), Files.exists(second.data()));
            first.owner().close();
            second.owner().close();
            verify(firstAdmin).afterTestClass(getClass());
            verify(secondAdmin).afterTestClass(getClass());
        }
        finally
        {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testIncompleteGroupCleanupRetainsAllFiles(final boolean interrupt) throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "true");
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        final OwnedFile blocked = createOwner(admin, "blocked");
        final OwnedFile healthy = createOwner(mock(CALLS_REAL_METHODS), "healthy");
        final CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation ->
        {
            assertTrue(release.await(5, TimeUnit.SECONDS));
            return null;
        }).when(admin).afterTestClass(getClass());
        final ExecutorService executor = Executors.newFixedThreadPool(2);
        try
        {
            if (interrupt)
            {
                Thread.currentThread().interrupt();
            }
            final BrokerAdminException failure = assertThrows(BrokerAdminException.class,
                    () -> BrokerClassResources.closeAll(List.of(blocked.owner(), healthy.owner()),
                            executor, Duration.ofMillis(100)));
            assertTrue(interrupt ? failure.getCause() instanceof InterruptedException :
                    failure.getCause() instanceof TimeoutException);
            assertEquals(interrupt, Thread.currentThread().isInterrupted());
            Thread.interrupted();
            assertTrue(blocked.owner().isRetained());
            assertTrue(healthy.owner().isRetained());
            assertEquals("original", Files.readString(blocked.data()));
            assertEquals("original", Files.readString(healthy.data()));
        }
        finally
        {
            Thread.interrupted();
            release.countDown();
            executor.shutdown();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            blocked.owner().finishArtifacts();
            healthy.owner().finishArtifacts();
        }
        assertTrue(Files.exists(blocked.data()));
        assertTrue(Files.exists(healthy.data()));
    }

    @Test
    void testGroupUsesPolicyFromBeforeAnyMemberRestoresSettings() throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "false");
        final OwnedFile first = createOwner(mock(CALLS_REAL_METHODS), "first");
        final OwnedFile second = createOwner(mock(CALLS_REAL_METHODS), "second");
        first.owner().overrideProperty("broker.clean.between.tests", "true");
        BrokerClassResources.closeAll(List.of(first.owner(), second.owner()), Runnable::run, Duration.ofSeconds(5));
        assertEquals("false", System.getProperty("broker.clean.between.tests"));
        assertFalse(Files.exists(first.data()));
        assertFalse(Files.exists(second.data()));
    }

    @Test
    void testRejectedExecutorStillAttemptsEveryShutdownAndRetainsFiles() throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "true");
        final BrokerAdmin firstAdmin = mock(CALLS_REAL_METHODS);
        final BrokerAdmin secondAdmin = mock(CALLS_REAL_METHODS);
        final OwnedFile first = createOwner(firstAdmin, "first");
        final OwnedFile second = createOwner(secondAdmin, "second");
        final RejectedExecutionException rejection = new RejectedExecutionException("Executor stopped");
        assertSame(rejection, assertThrows(RejectedExecutionException.class,
                () -> BrokerClassResources.closeAll(List.of(first.owner(), second.owner()),
                        task -> { throw rejection; }, Duration.ofSeconds(5))));
        verify(firstAdmin).afterTestClass(getClass());
        verify(secondAdmin).afterTestClass(getClass());
        assertTrue(Files.exists(first.data()));
        assertTrue(Files.exists(second.data()));
    }

    private OwnedFile createOwner(final BrokerAdmin admin, final String name) throws IOException
    {
        final BrokerClassResources owner = new BrokerClassResources(getClass(), null);
        owner.attach(admin);
        final Path directory = DIRECTORIES.createDirectory(getTestName() + "-" + name);
        owner.registerDirectory(directory);
        return new OwnedFile(owner, Files.writeString(directory.resolve("data"), "original"));
    }

    private record OwnedFile(BrokerClassResources owner, Path data)
    {
    }

    @Test
    void testShutdownAndRestorationPrecedeDeletionAndUseEffectivePolicy() throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "false");
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        final BrokerClassResources owner = new BrokerClassResources(getClass(), null);
        owner.attach(admin);
        owner.overrideProperty("broker.clean.between.tests", "true");
        final Path root = DIRECTORIES.createDirectory(getTestName());
        owner.registerDirectory(root);
        final Path data = Files.writeString(root.resolve("data"), "original");
        final List<String> events = new ArrayList<>();
        doAnswer(invocation ->
        {
            assertTrue(Files.exists(data));
            assertEquals("true", System.getProperty("broker.clean.between.tests"));
            events.add("shutdown");
            return null;
        }).when(admin).afterTestClass(getClass());
        owner.restoreAfterShutdown(() ->
        {
            assertTrue(Files.exists(data));
            events.add("restore");
        });
        owner.close();
        owner.close();
        assertEquals(List.of("shutdown", "restore"), events);
        assertFalse(Files.exists(root));
        assertEquals("false", System.getProperty("broker.clean.between.tests"));
        verify(admin).afterTestClass(getClass());
    }

    @Test
    void testRestorationFailurePreservesOriginalFilesAndRestoresOtherSettings() throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "true");
        setTestSystemProperty("qpid.owner.test", "original");
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        final BrokerClassResources owner = new BrokerClassResources(getClass(), null);
        owner.attach(admin);
        final Path root = DIRECTORIES.createDirectory(getTestName());
        final Path data = Files.writeString(root.resolve("data"), "original");
        owner.registerDirectory(root);
        owner.overrideProperty("qpid.owner.test", "override");
        final RuntimeException failure = new IllegalStateException("Restore failed");
        owner.restoreAfterShutdown(() -> { throw failure; });
        assertSame(failure, assertThrows(IllegalStateException.class, owner::close));
        assertEquals("original", System.getProperty("qpid.owner.test"));
        assertEquals("original", Files.readString(data));
    }

    @Test
    void testPartialInvocationIsClosedOnceAndRestoresSettingsAfterCleanupFailure() throws Exception
    {
        final Method method = getClass().getDeclaredMethod(getTestName());
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        final BrokerClassResources owner = new BrokerClassResources(getClass(), null);
        owner.attach(admin);
        final RuntimeException setup = new IllegalStateException("Setup failed");
        final RuntimeException cleanup = new IllegalStateException("Cleanup failed");
        doThrow(setup).when(admin).beforeTestMethod(eq(getClass()), eq(method), anyString());
        doThrow(cleanup).when(admin).afterTestMethod(getClass(), method);
        final BrokerInvocationResources invocation = owner.invocation(method, "[repetition:1]");
        final List<String> events = new ArrayList<>();
        invocation.restoreAfterInvocation(() -> events.add("restore authentication"));
        assertSame(setup, assertThrows(IllegalStateException.class, invocation::start));
        assertSame(cleanup, assertThrows(IllegalStateException.class, invocation::close));
        invocation.close();
        owner.close();
        assertEquals(List.of("restore authentication"), events);
        assertTrue(owner.isRetained());
        verify(admin).afterTestMethod(getClass(), method);
    }

    @Test
    void testRepeatedContextIdentitiesHaveBoundedSafeUniqueNames() throws Exception
    {
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        final BrokerClassResources owner = new BrokerClassResources(getClass(), null);
        owner.attach(admin);
        final Method method = getClass().getDeclaredMethod(getTestName());
        for (int i = 0; i < 2; i++)
        {
            final BrokerInvocationResources invocation = owner.invocation(method, "a:/\\".repeat(500));
            invocation.start();
            invocation.close();
        }
        final ArgumentCaptor<String> names = ArgumentCaptor.captor();
        verify(admin, times(2)).beforeTestMethod(eq(getClass()), eq(method), names.capture());
        assertEquals(2, names.getAllValues().stream().distinct().count());
        names.getAllValues().forEach(name -> assertTrue(name.length() < 64 && name.matches("[A-Za-z0-9_-]+")));
        owner.close();
    }
}
