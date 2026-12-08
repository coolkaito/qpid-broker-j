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
package org.apache.qpid.server.store.berkeleydb.replication;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.testkit.engine.EngineExecutionResults;
import org.junit.platform.testkit.engine.EngineTestKit;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;

import org.apache.qpid.test.utils.QpidUnitTestExtension;
import org.apache.qpid.test.utils.SystemPropertySetter;

@ExtendWith(QpidUnitTestExtension.class)
class GroupBrokerAdminExtensionTest
{
    private static final List<String> EVENTS = new ArrayList<>();

    @RegisterExtension
    static final SystemPropertySetter SYSTEM_PROPERTIES = new SystemPropertySetter();

    private static String _failurePhase;

    @BeforeEach
    void setUp()
    {
        SYSTEM_PROPERTIES.setSystemProperty("virtualhostnode.type", "BDB");
        _failurePhase = "success";
        EVENTS.clear();
    }

    @ParameterizedTest
    @ValueSource(strings = {"beforeAll", "beforeEach", "test", "afterEach", "afterAll", "success", "abort",
            "abortThenTeardownFailure", "abort-beforeAll", "abort-afterAll", "afterAllCallback"})
    void testFailuresAreRecordedBeforeClassCleanup(final String phase)
    {
        _failurePhase = phase;
        try (final MockedConstruction<GroupBrokerAdmin> admins = mockAdmin())
        {
            final EngineExecutionResults results = runCase();
            final GroupBrokerAdmin admin = admins.constructed().get(0);
            verify(admin).beforeTestClass(LifecycleCase.class);
            if ("beforeAll".equals(phase) || "afterAll".equals(phase) || "afterAllCallback".equals(phase))
            {
                results.containerEvents().assertStatistics(statistics -> statistics.failed(1));
            }
            else if (phase.startsWith("abort-"))
            {
                results.containerEvents().assertStatistics(statistics -> statistics.aborted(1).failed(0));
            }
            else if ("abort".equals(phase))
            {
                results.testEvents().assertStatistics(statistics -> statistics.aborted(1).failed(0));
            }
            else
            {
                results.testEvents().assertStatistics(statistics -> statistics.failed("success".equals(phase) ? 0 : 1));
            }
            if ("success".equals(phase) || "abort".equals(phase) || phase.startsWith("abort-"))
            {
                verify(admin, never()).preserveTestArtifacts();
            }
            else
            {
                final InOrder order = inOrder(admin);
                order.verify(admin, atLeastOnce()).preserveTestArtifacts();
                order.verify(admin).afterTestClass(LifecycleCase.class);
            }
            if (!"beforeAll".equals(phase) && !"abort-beforeAll".equals(phase))
            {
                verify(admin).beforeTestMethod(eq(LifecycleCase.class), any());
                verify(admin).afterTestMethod(eq(LifecycleCase.class), any());
                assertTrue(EVENTS.indexOf("afterEach") < EVENTS.indexOf("invocationCleanup"));
            }
            verify(admin).afterTestClass(LifecycleCase.class);
            assertTrue(EVENTS.indexOf("afterAll") < EVENTS.indexOf("shutdown"));
            assertEquals("shutdown", EVENTS.get(EVENTS.size() - 1));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"class", "invocation"})
    void testPartialSetupStillClosesRegisteredResources(final String scope)
    {
        final RuntimeException setup = new IllegalStateException("Deliberate setup failure");
        try (final MockedConstruction<GroupBrokerAdmin> admins = mockConstruction(GroupBrokerAdmin.class,
                (admin, context) ->
                {
                    if ("class".equals(scope))
                    {
                        doThrow(setup).when(admin).beforeTestClass(any());
                    }
                    else
                    {
                        doThrow(setup).when(admin).beforeTestMethod(any(), any());
                    }
                }))
        {
            final EngineExecutionResults results = runCase();
            final GroupBrokerAdmin admin = admins.constructed().get(0);
            if ("class".equals(scope))
            {
                results.containerEvents().assertStatistics(statistics -> statistics.failed(1));
            }
            else
            {
                results.testEvents().assertStatistics(statistics -> statistics.failed(1));
                verify(admin).afterTestMethod(eq(LifecycleCase.class), any());
            }
            final InOrder order = inOrder(admin);
            order.verify(admin, atLeastOnce()).preserveTestArtifacts();
            order.verify(admin).afterTestClass(LifecycleCase.class);
        }
    }

    @Test
    void testCleanupFailureDoesNotReplaceTestFailure()
    {
        _failurePhase = "test";
        final RuntimeException cleanup = new IllegalStateException("Deliberate cleanup failure");
        try (final MockedConstruction<GroupBrokerAdmin> admins = mockConstruction(GroupBrokerAdmin.class,
                (admin, context) -> doThrow(cleanup).when(admin).afterTestMethod(any(), any())))
        {
            final EngineExecutionResults results = runCase();
            results.testEvents().assertStatistics(statistics -> statistics.failed(1));
            final Throwable failure = results.testEvents().failed().stream().findFirst().orElseThrow()
                    .getPayload(TestExecutionResult.class).orElseThrow().getThrowable().orElseThrow();
            assertEquals("Deliberate test failure", failure.getMessage());
            assertTrue(Arrays.asList(failure.getSuppressed()).contains(cleanup));
            final GroupBrokerAdmin admin = admins.constructed().get(0);
            verify(admin).afterTestMethod(eq(LifecycleCase.class), any());
            verify(admin).afterTestClass(LifecycleCase.class);
        }
    }

    @Test
    void testGroupStartupCleanupKeepsOriginalFailure()
    {
        final GroupBrokerAdmin admin = spy(new GroupBrokerAdmin());
        final ExecutorService executor = mock();
        final RejectedExecutionException setup = new RejectedExecutionException("Deliberate startup failure");
        final RuntimeException cleanup = new IllegalStateException("Deliberate shutdown failure");
        doThrow(setup).when(executor).execute(any(Runnable.class));
        doThrow(cleanup).when(admin).afterTestClass(LifecycleCase.class);
        try (final MockedStatic<Executors> executors = mockStatic(Executors.class))
        {
            executors.when(() -> Executors.newFixedThreadPool(2)).thenReturn(executor);
            assertSame(setup, assertThrows(RejectedExecutionException.class,
                    () -> admin.beforeTestClass(LifecycleCase.class)));
            assertEquals(1, setup.getSuppressed().length);
            assertSame(cleanup, setup.getSuppressed()[0]);
            final InOrder order = inOrder(admin);
            order.verify(admin).preserveTestArtifacts();
            order.verify(admin).afterTestClass(LifecycleCase.class);
        }
    }

    @Test
    void testConstructorFailureRetainsAndClosesGroup()
    {
        try (final MockedConstruction<GroupBrokerAdmin> admins = mockAdmin())
        {
            EngineTestKit.engine("junit-jupiter").selectors(selectClass(ConstructorFailure.class)).execute()
                    .testEvents().assertStatistics(statistics -> statistics.failed(1));
            final GroupBrokerAdmin admin = admins.constructed().get(0);
            verify(admin, never()).beforeTestMethod(any(), any());
            final InOrder order = inOrder(admin);
            order.verify(admin, atLeastOnce()).preserveTestArtifacts();
            order.verify(admin).afterTestClass(ConstructorFailure.class);
        }
    }

    @Test
    void testNonBdbProfileDoesNotStartOrRetainGroup()
    {
        SYSTEM_PROPERTIES.setSystemProperty("virtualhostnode.type", "Memory");
        try (final MockedConstruction<GroupBrokerAdmin> admins = mockAdmin())
        {
            runCase().containerEvents().assertStatistics(statistics -> statistics.aborted(1).failed(0));
            final GroupBrokerAdmin admin = admins.constructed().get(0);
            verify(admin, never()).beforeTestClass(any());
            verify(admin, never()).preserveTestArtifacts();
            verify(admin).afterTestClass(LifecycleCase.class);
        }
    }

    private EngineExecutionResults runCase()
    {
        return EngineTestKit.engine("junit-jupiter").selectors(selectClass(LifecycleCase.class)).execute();
    }

    private MockedConstruction<GroupBrokerAdmin> mockAdmin()
    {
        return mockConstruction(GroupBrokerAdmin.class, (admin, context) ->
        {
            doAnswer(invocation -> { EVENTS.add("invocationCleanup"); return null; })
                    .when(admin).afterTestMethod(any(), any());
            doAnswer(invocation -> { EVENTS.add("shutdown"); return null; }).when(admin).afterTestClass(any());
        });
    }

    @ExtendWith(LateFailure.class)
    public static class LifecycleCase extends GroupJmsTestBase
    {
        @BeforeAll
        public static void beforeAll()
        {
            failAt("beforeAll");
        }

        @BeforeEach
        void beforeEach()
        {
            failAt("beforeEach");
        }

        @Test
        public void exercise()
        {
            assumeTrue(!"abort".equals(_failurePhase) && !"abortThenTeardownFailure".equals(_failurePhase),
                    "Deliberate assumption abort");
            failAt("test");
        }

        @AfterEach
        void afterEach()
        {
            EVENTS.add("afterEach");
            failAt("afterEach");
            if ("abortThenTeardownFailure".equals(_failurePhase))
            {
                fail("Deliberate teardown failure after abort");
            }
        }

        @AfterAll
        public static void afterAll()
        {
            EVENTS.add("afterAll");
            failAt("afterAll");
        }

        private static void failAt(final String phase)
        {
            assumeTrue(!("abort-" + phase).equals(_failurePhase), "Deliberate class lifecycle abort");
            if (phase.equals(_failurePhase))
            {
                fail("Deliberate " + phase + " failure");
            }
        }
    }

    public static class LateFailure implements AfterAllCallback
    {
        @Override
        public void afterAll(final ExtensionContext context)
        {
            if ("afterAllCallback".equals(_failurePhase))
            {
                fail("Deliberate late extension failure");
            }
        }
    }

    public static class ConstructorFailure extends GroupJmsTestBase
    {
        public ConstructorFailure()
        {
            throw new IllegalStateException("Deliberate constructor failure");
        }

        @Test
        public void exercise()
        {
        }
    }
}
