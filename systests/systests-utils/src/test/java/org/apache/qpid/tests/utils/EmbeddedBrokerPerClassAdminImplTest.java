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
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Principal;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

import org.apache.qpid.server.SystemLauncher;
import org.apache.qpid.server.SystemLauncherListener;
import org.apache.qpid.server.model.Broker;
import org.apache.qpid.server.model.ConfiguredObject;
import org.apache.qpid.server.model.Port;
import org.apache.qpid.server.model.SystemConfig;
import org.apache.qpid.server.model.VirtualHostNode;
import org.apache.qpid.server.model.port.AmqpPort;
import org.apache.qpid.server.virtualhost.QueueManagingVirtualHost;
import org.apache.qpid.test.utils.UnitTestBase;

class EmbeddedBrokerPerClassAdminImplTest extends UnitTestBase
{
    private static final String TEST_PROPERTY = "qpid.test.embedded.cleanup";

    private Path _workDirectory;
    private Thread.UncaughtExceptionHandler _uncaughtExceptionHandler;
    private SystemLauncherListener[] _launcherListeners;

    @BeforeEach
    void setUp()
    {
        _workDirectory = null;
        _uncaughtExceptionHandler = Thread.getDefaultUncaughtExceptionHandler();
        setTestSystemProperty("broker.clean.between.tests", "true");
        setTestSystemProperty(TEST_PROPERTY, "original");
    }

    @AfterEach
    void tearDown() throws Exception
    {
        Thread.setDefaultUncaughtExceptionHandler(_uncaughtExceptionHandler);
    }

    @Test
    void testShutdownDeletesWorkDirectoryAndRestoresProperties() throws Exception
    {
        try (final MockedConstruction<SystemLauncher> launchers = mockLauncher(null, null))
        {
            final EmbeddedBrokerPerClassAdminImpl admin = new EmbeddedBrokerPerClassAdminImpl();
            admin.beforeTestClass(ConfiguredTest.class);
            assertTrue(Files.exists(_workDirectory.resolve("store/data")));
            assertEquals("changed", System.getProperty(TEST_PROPERTY));

            admin.afterTestClass(ConfiguredTest.class);

            verify(launchers.constructed().get(0)).shutdown();
            assertFalse(Files.exists(_workDirectory));
            assertEquals("original", System.getProperty(TEST_PROPERTY));
        }
    }

    @Test
    void testStartupFailurePreservesWorkDirectoryAndRestoresProperties() throws Exception
    {
        final RuntimeException startupFailure = new IllegalStateException("Startup failed");
        try (final MockedConstruction<SystemLauncher> launchers = mockLauncher(startupFailure, null))
        {
            final EmbeddedBrokerPerClassAdminImpl admin = new EmbeddedBrokerPerClassAdminImpl();
            final BrokerAdminException exception = assertThrows(BrokerAdminException.class,
                    () -> admin.beforeTestClass(ConfiguredTest.class));

            assertSame(startupFailure, exception.getCause());
            verify(launchers.constructed().get(0)).shutdown();
            assertTrue(Files.exists(_workDirectory.resolve("store/data")));
            assertEquals("original", System.getProperty(TEST_PROPERTY));
        }
    }

    @Test
    void testShutdownFailurePreservesWorkDirectoryAndRestoresProperties() throws Exception
    {
        final RuntimeException shutdownFailure = new IllegalStateException("Shutdown failed");
        try (final MockedConstruction<SystemLauncher> launchers = mockLauncher(null, shutdownFailure))
        {
            final EmbeddedBrokerPerClassAdminImpl admin = new EmbeddedBrokerPerClassAdminImpl();
            admin.beforeTestClass(ConfiguredTest.class);

            assertSame(shutdownFailure,
                    assertThrows(IllegalStateException.class, () -> admin.afterTestClass(ConfiguredTest.class)));
            assertTrue(Files.exists(_workDirectory.resolve("store/data")));
            assertEquals("original", System.getProperty(TEST_PROPERTY));
        }
    }

    @Test
    void testCleanupFailureDoesNotHideStartupFailure() throws Exception
    {
        final RuntimeException startupFailure = new IllegalStateException("Startup failed");
        final RuntimeException shutdownFailure = new IllegalStateException("Shutdown failed");
        try (final MockedConstruction<SystemLauncher> launchers = mockLauncher(startupFailure, shutdownFailure))
        {
            final EmbeddedBrokerPerClassAdminImpl admin = new EmbeddedBrokerPerClassAdminImpl();
            final BrokerAdminException exception = assertThrows(BrokerAdminException.class,
                    () -> admin.beforeTestClass(ConfiguredTest.class));

            assertSame(startupFailure, exception.getCause());
            assertEquals(1, startupFailure.getSuppressed().length);
            assertSame(shutdownFailure, startupFailure.getSuppressed()[0]);
            assertTrue(Files.exists(_workDirectory.resolve("store/data")));
            assertEquals("original", System.getProperty(TEST_PROPERTY));
        }
    }

    @Test
    void testReportedShutdownTimeoutPreservesWorkDirectoryAndRestoresProperties() throws Exception
    {
        final TimeoutException shutdownFailure = new TimeoutException("Shutdown timed out");
        try (final MockedConstruction<SystemLauncher> launchers = mockLauncher(null, null))
        {
            final EmbeddedBrokerPerClassAdminImpl admin = new EmbeddedBrokerPerClassAdminImpl();
            admin.beforeTestClass(ConfiguredTest.class);
            doAnswer(invocation ->
            {
                for (final SystemLauncherListener listener : _launcherListeners)
                {
                    listener.exceptionOnShutdown(shutdownFailure);
                }
                return null;
            }).when(launchers.constructed().get(0)).shutdown();

            final BrokerAdminException exception = assertThrows(BrokerAdminException.class,
                    () -> admin.afterTestClass(ConfiguredTest.class));

            assertSame(shutdownFailure, exception.getCause());
            assertTrue(Files.exists(_workDirectory.resolve("store/data")));
            assertEquals("original", System.getProperty(TEST_PROPERTY));
        }
    }

    @Test
    void testFailedTestPreservesWorkDirectoryAfterSuccessfulShutdown() throws Exception
    {
        try (final MockedConstruction<SystemLauncher> launchers = mockLauncher(null, null))
        {
            final EmbeddedBrokerPerClassAdminImpl admin = new EmbeddedBrokerPerClassAdminImpl();
            admin.beforeTestClass(ConfiguredTest.class);
            admin.preserveTestArtifacts();
            admin.afterTestClass(ConfiguredTest.class);

            verify(launchers.constructed().get(0)).shutdown();
            assertTrue(Files.exists(_workDirectory.resolve("store/data")));
            assertEquals("original", System.getProperty(TEST_PROPERTY));
        }
    }

    @Test
    void testCleanupCanBeDisabled() throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "false");
        try (final MockedConstruction<SystemLauncher> launchers = mockLauncher(null, null))
        {
            final EmbeddedBrokerPerClassAdminImpl admin = new EmbeddedBrokerPerClassAdminImpl();
            admin.beforeTestClass(ConfiguredTest.class);
            admin.afterTestClass(ConfiguredTest.class);

            assertTrue(Files.exists(_workDirectory.resolve("store/data")));
            assertEquals("original", System.getProperty(TEST_PROPERTY));
        }
    }

    @ParameterizedTest
    @CsvSource({"true,false", "true,true", "false,false"})
    void testMethodCleanupRespectsDiagnosticRetention(final boolean clean, final boolean preserve) throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", Boolean.toString(clean));
        try (final MockedConstruction<SystemLauncher> launchers = mockLauncher(null, null))
        {
            final EmbeddedBrokerPerClassAdminImpl admin = new EmbeddedBrokerPerClassAdminImpl();
            admin.beforeTestClass(ConfiguredTest.class);
            final SystemConfig<?> systemConfig = mock();
            final Broker<?> broker = mock();
            final VirtualHostNode<?> node = mock();
            when(node.getName()).thenReturn("testNode");
            final QueueManagingVirtualHost<?> host = mock();
            doReturn(host).when(node).getVirtualHost();
            final Principal principal = mock();
            doReturn(broker).when(systemConfig).getContainer();
            doReturn(node).when(broker).createChild(eq(VirtualHostNode.class), anyMap());
            when(launchers.constructed().get(0).getSystemPrincipal()).thenReturn(principal);
            for (final SystemLauncherListener listener : _launcherListeners)
            {
                listener.beforeStartup();
                listener.onContainerResolve(systemConfig);
                listener.afterStartup();
            }
            final Method method = ConfiguredTest.class.getMethod("testMethod");
            admin.beforeTestMethod(ConfiguredTest.class, method);
            if (preserve)
            {
                admin.preserveTestArtifacts();
            }
            admin.afterTestMethod(ConfiguredTest.class, method);
            admin.afterTestClass(ConfiguredTest.class);

            verify(node).setAttributes(Map.of(VirtualHostNode.DEFAULT_VIRTUAL_HOST_NODE, false));
            verify(node).stop();
            verify(node).close();
            verify(node, never()).delete();
            if (!clean || preserve)
            {
                verify(node, never()).delete();
                assertTrue(Files.exists(_workDirectory));
            }
            else
            {
                assertFalse(Files.exists(_workDirectory));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"close", "restore", "both", "error", "principal"})
    void testCleanupFailureRestoresAuthenticationAndClearsInvocation(final String phase) throws Exception
    {
        final boolean closeFails = Set.of("close", "both", "error").contains(phase);
        final boolean restoreFails = Set.of("restore", "both", "error").contains(phase);
        final Throwable cleanupFailure = "error".equals(phase) ? new AssertionError("Cleanup failed") :
                new IllegalStateException("Cleanup failed");
        final Throwable restoreFailure = "error".equals(phase) ? new AssertionError("Restore failed") :
                new IllegalStateException("Restore failed");
        try (final MockedConstruction<SystemLauncher> launchers = mockLauncher(null, null))
        {
            final EmbeddedBrokerPerClassAdminImpl admin = new EmbeddedBrokerPerClassAdminImpl();
            admin.beforeTestClass(ConfiguredTest.class);
            final SystemLauncher launcher = launchers.constructed().get(0);
            final SystemConfig<?> systemConfig = mock();
            final Broker<?> broker = mock();
            final VirtualHostNode<?> node = mockVirtualHostNode("oauth-node");
            final VirtualHostNode<?> nextNode = mockVirtualHostNode("next-node");
            final AmqpPort<?> port = mock();
            when(port.getName()).thenReturn("AMQP");
            doReturn(Set.of(port)).when(broker).getPorts();
            doReturn(broker).when(systemConfig).getContainer();
            doReturn(node, nextNode).when(broker).createChild(eq(VirtualHostNode.class), anyMap());
            final Principal principal = mock();
            when(launcher.getSystemPrincipal()).thenReturn(principal);
            for (final SystemLauncherListener listener : _launcherListeners)
            {
                listener.beforeStartup();
                listener.onContainerResolve(systemConfig);
                listener.afterStartup();
            }
            final Method method = ConfiguredTest.class.getMethod("testMethod");
            admin.preserveTestArtifacts();
            admin.beforeTestMethod(ConfiguredTest.class, method);

            // Model OAuth setup without starting its TLS endpoint.
            final Field originalProvider = EmbeddedBrokerPerClassAdminImpl.class.getDeclaredField("_tempAuthProvider");
            originalProvider.setAccessible(true);
            originalProvider.set(admin, "plain");
            final AtomicReference<String> provider = new AtomicReference<>("testOAuthProvider");
            doAnswer(invocation ->
            {
                if (restoreFails)
                {
                    throw restoreFailure;
                }
                provider.set("plain");
                return null;
            }).when(port).setAttributes(Map.of(Port.AUTHENTICATION_PROVIDER, "plain"));
            if ("principal".equals(phase))
            {
                when(launcher.getSystemPrincipal()).thenThrow(cleanupFailure);
            }
            if (closeFails)
            {
                doThrow(cleanupFailure).when(node).close();
            }

            final Throwable failure = assertThrows(Throwable.class,
                    () -> admin.finishInvocationRuntime(ConfiguredTest.class,
                            ConfiguredTest.class.getMethod("testOAuthMethod")));
            assertSame("restore".equals(phase) ? restoreFailure : cleanupFailure, failure);
            assertEquals(closeFails && restoreFails ? 1L : 0L, Arrays.stream(failure.getSuppressed())
                    .filter(suppressed -> suppressed == restoreFailure).count());
            verify(port).setAttributes(Map.of(Port.AUTHENTICATION_PROVIDER, "plain"));
            assertNull(admin.getVirtualHostName());
            assertEquals(restoreFails ? "testOAuthProvider" : "plain", provider.get());
            if ("close".equals(phase))
            {
                admin.beforeTestMethod(ConfiguredTest.class, method);
                admin.afterTestMethod(ConfiguredTest.class, method);
                verify(nextNode).close();
                assertEquals("plain", provider.get(), "The next method must use the original provider");
            }
            admin.afterTestClass(ConfiguredTest.class);
            assertTrue(Files.exists(_workDirectory), "Method cleanup must keep class-level diagnostic retention");
        }
    }

    private VirtualHostNode<?> mockVirtualHostNode(final String name)
    {
        final VirtualHostNode<?> node = mock();
        when(node.getName()).thenReturn(name);
        final QueueManagingVirtualHost<?> host = mock();
        doReturn(host).when(node).getVirtualHost();
        return node;
    }

    private MockedConstruction<SystemLauncher> mockLauncher(final RuntimeException startupFailure,
                                                            final RuntimeException shutdownFailure)
    {
        return mockConstruction(SystemLauncher.class, (launcher, context) ->
        {
            _launcherListeners = (SystemLauncherListener[]) context.arguments().get(0);
            doAnswer(invocation ->
            {
                final Map<String, Object> attributes = invocation.getArgument(0);
                final Map<?, ?> brokerContext = (Map<?, ?>) attributes.get(ConfiguredObject.CONTEXT);
                _workDirectory = Path.of((String) brokerContext.get("qpid.work_dir"));
                Files.createDirectory(_workDirectory.resolve("store"));
                Files.writeString(_workDirectory.resolve("store/data"), "test store");
                if (startupFailure != null)
                {
                    throw startupFailure;
                }
                return null;
            }).when(launcher).startup(anyMap());
            if (shutdownFailure != null)
            {
                doThrow(shutdownFailure).when(launcher).shutdown();
            }
        });
    }

    @ConfigItem(name = TEST_PROPERTY, value = "changed", jvm = true)
    private static class ConfiguredTest
    {
        public void testMethod()
        {
        }

        @AddOAuth2MockProvider
        public void testOAuthMethod()
        {
        }
    }
}
