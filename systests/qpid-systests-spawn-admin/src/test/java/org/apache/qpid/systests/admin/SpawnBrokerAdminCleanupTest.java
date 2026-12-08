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
package org.apache.qpid.systests.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.SequenceInputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import javax.jms.Connection;
import javax.jms.Session;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.testkit.engine.EngineExecutionResults;
import org.junit.platform.testkit.engine.EngineTestKit;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.slf4j.LoggerFactory;

import org.apache.qpid.systests.AmqpManagementFacade;
import org.apache.qpid.systests.ConnectionBuilder;
import org.apache.qpid.systests.JmsProvider;
import org.apache.qpid.systests.Utils;
import org.apache.qpid.test.utils.ClassScopedTestDirectory;
import org.apache.qpid.test.utils.UnitTestBase;
import org.apache.qpid.tests.utils.BrokerAdmin;
import org.apache.qpid.tests.utils.BrokerClassResources;

class SpawnBrokerAdminCleanupTest extends UnitTestBase
{
    @RegisterExtension
    static final ClassScopedTestDirectory DIRECTORIES = new ClassScopedTestDirectory();

    private Path _temporaryDirectory;

    private Path _workDirectory;
    private Process _process;
    private ProcessHandle _processHandle;
    private SpawnBrokerAdmin _admin;

    @BeforeEach
    void setUp() throws Exception
    {
        _temporaryDirectory = DIRECTORIES.createDirectory(getTestName());
        _workDirectory = null;
        _admin = new SpawnBrokerAdmin();
        _process = mock();
        _processHandle = mock();
        when(_process.toHandle()).thenReturn(_processHandle);
        when(_process.getInputStream()).thenReturn(new ByteArrayInputStream(new byte[0]));
        when(_process.getErrorStream()).thenReturn(new ByteArrayInputStream(new byte[0]));
        when(_process.getOutputStream()).thenReturn(new ByteArrayOutputStream());
        when(_process.waitFor(anyLong(), eq(TimeUnit.NANOSECONDS))).thenAnswer(invocation ->
        {
            if (Thread.interrupted())
            {
                throw new InterruptedException("Interrupted while reaping the broker");
            }
            assertTrue(Files.exists(_workDirectory), "Working directory must remain until the process exits");
            return true;
        });
        setTestSystemProperty("broker.clean.between.tests", "true");
        setTestSystemProperty("qpid.initialConfigurationLocation", "classpath:spawn-broker.json");
        setTestSystemProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_SPAWN_BROKER_STARTUP_TIME, "1");
        setTestSystemProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_SPAWN_BROKER_SHUTDOWN_TIME, "25");
        setTestSystemProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_BROKER_OUTPUT_DRAIN_TIME, "1000");
        final Path classpath = Files.writeString(_temporaryDirectory.resolve("classpath.txt"), "unused");
        setTestSystemProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_BUILD_CLASSPATH_FILE, classpath.toString());
    }

    @AfterEach
    void tearDown() throws Exception
    {
        Thread.interrupted();
        when(_process.waitFor(anyLong(), eq(TimeUnit.NANOSECONDS))).thenReturn(true);
        _admin.close();
    }

    @Test
    void testProcessStartFailurePreservesWorkDirectory()
    {
        try (final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(new IOException("Cannot start")))
        {
            assertThrows(BrokerAdminException.class, () -> _admin.beforeTestClass(getClass()));
            assertTrue(Files.exists(_workDirectory.resolve("initial-configuration.json")));
        }
    }

    @Test
    void testStartupTimeoutReapsProcessAndPreservesWorkDirectory() throws Exception
    {
        try (final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            assertThrows(BrokerAdminException.class, () -> _admin.beforeTestClass(getClass()));

            verify(_processHandle).destroy();
            verify(_process, never()).destroy();
            verify(_process).waitFor(anyLong(), eq(TimeUnit.NANOSECONDS));
            verify(_process, never()).waitFor();
            assertTrue(Files.exists(_workDirectory));
        }
    }

    @Test
    void testInterruptedStartupStillReapsProcessAndPreservesWorkDirectory()
    {
        try (final MockedConstruction<ProcessBuilder> builders =
                mockProcessBuilder(null, Thread.currentThread()::interrupt))
        {
            assertThrows(BrokerAdminException.class, () -> _admin.beforeTestClass(getClass()));

            assertTrue(Thread.currentThread().isInterrupted());
            verify(_processHandle).destroyForcibly();
            assertTrue(Files.exists(_workDirectory));
        }
        finally
        {
            Thread.interrupted();
        }
    }

    @Test
    void testGracefulTerminationTimeoutEscalatesToBoundedForcedWait() throws Exception
    {
        when(_process.waitFor(anyLong(), eq(TimeUnit.NANOSECONDS))).thenReturn(false, true);
        try (final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            assertTimeout(Duration.ofSeconds(2),
                    () -> assertThrows(BrokerAdminException.class, () -> _admin.beforeTestClass(getClass())));

            final InOrder order = inOrder(_process, _processHandle);
            order.verify(_processHandle).destroy();
            order.verify(_process).waitFor(anyLong(), eq(TimeUnit.NANOSECONDS));
            order.verify(_processHandle).destroyForcibly();
            order.verify(_process).waitFor(anyLong(), eq(TimeUnit.NANOSECONDS));
            verify(_process, never()).waitFor();
            assertTrue(Files.exists(_workDirectory));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testGracefulShutdownTimeoutDrainsOutputThenFailsAndPreservesOriginalFiles(final boolean drainTimeout)
            throws Exception
    {
        System.setProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_SPAWN_BROKER_STARTUP_TIME, "1000");
        final String startupOutput = "BRK-1017 : Process : PID : 1234567890\n" +
                "BRK-1002 : Starting : Listening on TCP port 5672\nBRK-1004 : Qpid Broker Ready\n";
        final InputStream stream = spy(new ByteArrayInputStream(startupOutput.getBytes(StandardCharsets.UTF_8)));
        when(_process.getInputStream()).thenReturn(stream);
        when(_process.exitValue()).thenThrow(new IllegalThreadStateException()).thenReturn(137);
        when(_process.waitFor(anyLong(), eq(TimeUnit.NANOSECONDS))).thenReturn(false, true);
        final ExecutorService executor = mock();
        final Future<?> output = mock();
        when(executor.submit(any(Runnable.class))).thenAnswer(invocation ->
        {
            invocation.<Runnable>getArgument(0).run();
            return output;
        });
        when(output.isDone()).thenReturn(!drainTimeout);
        final TimeoutException timeout = new TimeoutException("Reader stalled");
        if (drainTimeout)
        {
            when(output.get(anyLong(), eq(TimeUnit.NANOSECONDS))).thenThrow(timeout);
        }
        try (final MockedStatic<Executors> executors = mockStatic(Executors.class);
             final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            executors.when(() -> Executors.newFixedThreadPool(eq(1), any(ThreadFactory.class))).thenReturn(executor);
            _admin.beforeTestClass(getClass());
            final Path original = Files.writeString(_workDirectory.resolve("original-store-data"),
                    "diagnostic evidence");

            final BrokerAdminException failure = assertTimeout(Duration.ofSeconds(2),
                    () -> assertThrows(BrokerAdminException.class, () -> _admin.afterTestClass(getClass())));

            assertTrue(failure.getMessage().contains("forced termination"));
            assertEquals(drainTimeout ? 1 : 0, failure.getSuppressed().length);
            if (drainTimeout)
            {
                assertSame(timeout, failure.getSuppressed()[0].getCause());
                verify(output).cancel(true);
            }
            final InOrder order = inOrder(_process, _processHandle, output, stream);
            order.verify(_processHandle).destroy();
            order.verify(_process).waitFor(anyLong(), eq(TimeUnit.NANOSECONDS));
            order.verify(_processHandle).destroyForcibly();
            order.verify(_process).waitFor(anyLong(), eq(TimeUnit.NANOSECONDS));
            order.verify(output).get(anyLong(), eq(TimeUnit.NANOSECONDS));
            if (!drainTimeout)
            {
                order.verify(stream).close();
            }
            verify(executor).shutdown();
            assertEquals("diagnostic evidence", Files.readString(original));
            _admin.afterTestClass(getClass());
            verify(_process, times(2)).waitFor(anyLong(), eq(TimeUnit.NANOSECONDS));
        }
    }

    @Test
    void testForcedTerminationTimeoutPreservesStartupFailureAndStore() throws Exception
    {
        when(_process.waitFor(anyLong(), eq(TimeUnit.NANOSECONDS))).thenReturn(false);
        try (final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            final BrokerAdminException failure = assertTimeout(Duration.ofSeconds(2),
                    () -> assertThrows(BrokerAdminException.class, () -> _admin.beforeTestClass(getClass())));

            assertTrue(failure.getMessage().contains("failed to become ready"));
            assertEquals(1, failure.getSuppressed().length);
            assertInstanceOf(BrokerAdminException.class, failure.getSuppressed()[0]);
            verify(_process, times(2)).waitFor(anyLong(), eq(TimeUnit.NANOSECONDS));
            verify(_process, never()).waitFor();
            assertTrue(Files.exists(_workDirectory.resolve("initial-configuration.json")));
        }
    }

    @Test
    void testCleanupErrorDoesNotReplaceStartupFailure()
    {
        final Error cleanup = new AssertionError("Termination request failed");
        when(_process.toHandle()).thenThrow(cleanup);
        try (final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            final BrokerAdminException failure = assertThrows(BrokerAdminException.class,
                    () -> _admin.beforeTestClass(getClass()));
            assertTrue(failure.getMessage().contains("failed to become ready"));
            assertEquals(1, failure.getSuppressed().length);
            assertSame(cleanup, failure.getSuppressed()[0]);
            assertTrue(Files.exists(_workDirectory.resolve("initial-configuration.json")));
        }
        finally
        {
            doReturn(_processHandle).when(_process).toHandle();
        }
    }

    @Test
    void testInterruptedForcedWaitRemainsBoundedAndRestoresInterrupt() throws Exception
    {
        when(_process.waitFor(anyLong(), eq(TimeUnit.NANOSECONDS)))
                .thenReturn(false).thenThrow(new InterruptedException("Interrupted forced wait")).thenReturn(true);
        try (final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            assertThrows(BrokerAdminException.class, () -> _admin.beforeTestClass(getClass()));

            assertTrue(Thread.currentThread().isInterrupted());
            verify(_processHandle).destroyForcibly();
            verify(_process, never()).waitFor();
        }
        finally
        {
            Thread.interrupted();
        }
    }

    @ParameterizedTest
    @CsvSource({"true,false", "true,true", "false,false"})
    void testSuccessfulShutdownRespectsDiagnosticRetention(final boolean clean, final boolean preserve) throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", Boolean.toString(clean));
        // setUp has already registered the original value for restoration.
        System.setProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_SPAWN_BROKER_STARTUP_TIME, "1000");
        final String output = "BRK-1017 : Process : PID : 1234567890\n" +
                "BRK-1002 : Starting : Listening on TCP port 5672\nBRK-1004 : Qpid Broker Ready\n";
        when(_process.getInputStream()).thenReturn(new ByteArrayInputStream(output.getBytes(StandardCharsets.UTF_8)));
        when(_process.exitValue()).thenThrow(new IllegalThreadStateException()).thenReturn(0);
        try (final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            _admin.beforeTestClass(getClass());
            if (preserve)
            {
                _admin.preserveTestArtifacts();
            }
            _admin.afterTestClass(getClass());

            assertEquals(!clean || preserve, Files.exists(_workDirectory));
        }
    }

    @ParameterizedTest
    @CsvSource({"true,false", "true,true", "false,false"})
    void testMethodCleanupRespectsDiagnosticRetention(final boolean clean, final boolean preserve) throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", Boolean.toString(clean));
        System.setProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_SPAWN_BROKER_STARTUP_TIME, "1000");
        final String output = "BRK-1017 : Process : PID : 1234567890\n" +
                "BRK-1002 : Starting : Listening on TCP port 5672\nBRK-1004 : Qpid Broker Ready\n";
        when(_process.getInputStream()).thenReturn(new ByteArrayInputStream(output.getBytes(StandardCharsets.UTF_8)));
        when(_process.exitValue()).thenThrow(new IllegalThreadStateException()).thenReturn(0);
        _admin = spy(_admin);
        doReturn(new InetSocketAddress("localhost", 5672)).when(_admin).getBrokerAddress(any());
        final JmsProvider provider = mock();
        final ConnectionBuilder connectionBuilder = mock(RETURNS_SELF);
        final Connection connection = mock();
        final Session session = mock();
        final AmqpManagementFacade facade = mock();
        final AtomicReference<String> nodeState = new AtomicReference<>("ACTIVE");
        when(facade.readEntityUsingAmqpManagement(session, "org.apache.qpid.VirtualHostNode", "testNode", false))
                .thenAnswer(invocation -> Map.of("state", nodeState.get()));
        when(facade.updateEntityUsingAmqpManagementAndReceiveResponse(eq("testNode"),
                eq("org.apache.qpid.VirtualHostNode"), anyMap(), eq(session))).thenAnswer(invocation ->
        {
            final Map<String, Object> attributes = invocation.getArgument(2);
            nodeState.set((String) attributes.get("desiredState"));
            return Map.of();
        });
        when(provider.getConnectionBuilder()).thenReturn(connectionBuilder);
        when(connectionBuilder.build()).thenReturn(connection);
        when(connection.createSession(false, Session.AUTO_ACKNOWLEDGE)).thenReturn(session);
        try (final MockedStatic<Utils> utils = mockStatic(Utils.class);
             final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            utils.when(Utils::getJmsProvider).thenReturn(provider);
            utils.when(Utils::getAmqpManagementFacade).thenReturn(facade);
            _admin.beforeTestClass(getClass());
            _admin.createVirtualHostNode("testNode", "Memory", new HashMap<>());
            if (preserve)
            {
                _admin.preserveTestArtifacts();
            }
            _admin.finishInvocationRuntime(getClass(), getClass().getDeclaredMethod("testCleanupCanBeDisabled"));

            verify(facade, never()).deleteEntityUsingAmqpManagement(any(), any(), any());
            verify(facade).updateEntityUsingAmqpManagementAndReceiveResponse("testNode",
                    "org.apache.qpid.VirtualHostNode",
                    Map.of("defaultVirtualHostNode", false, "desiredState", "STOPPED"), session);
            _admin.afterTestClass(getClass());
        }
    }

    @Test
    void testOutputIsDrainedBeforeStreamsAreClosed() throws Exception
    {
        final ExecutorService executor = mock();
        final Future<?> output = mock();
        final InputStream stream = mock();
        when(_process.getInputStream()).thenReturn(stream);
        when(executor.submit(any(Runnable.class))).thenAnswer(invocation -> output);
        when(output.isDone()).thenReturn(true);
        try (final MockedStatic<Executors> executors = mockStatic(Executors.class);
             final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            executors.when(() -> Executors.newFixedThreadPool(eq(1), any(ThreadFactory.class))).thenReturn(executor);
            assertThrows(BrokerAdminException.class, () -> _admin.beforeTestClass(getClass()));

            final InOrder order = inOrder(_process, output, stream);
            order.verify(_process).waitFor(anyLong(), eq(TimeUnit.NANOSECONDS));
            order.verify(output).get(anyLong(), eq(TimeUnit.NANOSECONDS));
            order.verify(stream).close();
        }
    }

    @Test
    void testOutputDrainTimeoutDoesNotBlockShutdown() throws Exception
    {
        final ExecutorService executor = mock();
        final Future<?> output = mock();
        when(executor.submit(any(Runnable.class))).thenAnswer(invocation -> output);
        final TimeoutException timeout = new TimeoutException("Reader stalled");
        when(output.get(anyLong(), eq(TimeUnit.NANOSECONDS))).thenThrow(timeout);
        try (final MockedStatic<Executors> executors = mockStatic(Executors.class);
             final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            executors.when(() -> Executors.newFixedThreadPool(eq(1), any(ThreadFactory.class))).thenReturn(executor);
            final BrokerAdminException failure = assertTimeout(Duration.ofSeconds(2),
                    () -> assertThrows(BrokerAdminException.class, () -> _admin.beforeTestClass(getClass())));

            assertTrue(failure.getMessage().contains("failed to become ready"));
            assertEquals(1, failure.getSuppressed().length);
            assertSame(timeout, failure.getSuppressed()[0].getCause());
            verify(output).cancel(true);
            verify(executor).shutdown();
            assertTrue(Files.exists(_workDirectory));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"timeout", "readerFailure", "interrupted"})
    void testOutputDrainFailureFailsClassAfterPassingTest(final String mode) throws Exception
    {
        System.setProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_SPAWN_BROKER_STARTUP_TIME, "1000");
        System.setProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_BROKER_OUTPUT_DRAIN_TIME, "5");
        final String startupOutput = "BRK-1017 : Process : PID : 1234567890\n" +
                "BRK-1002 : Starting : Listening on TCP port 5672\nBRK-1004 : Qpid Broker Ready\n";
        when(_process.getInputStream()).thenReturn(
                new ByteArrayInputStream(startupOutput.getBytes(StandardCharsets.UTF_8)));
        when(_process.exitValue()).thenThrow(new IllegalThreadStateException()).thenReturn(0);
        final ExecutorService executor = mock();
        final Future<?> output = mock();
        when(executor.submit(any(Runnable.class))).thenAnswer(invocation ->
        {
            invocation.<Runnable>getArgument(0).run();
            return output;
        });
        final Exception cause;
        if ("readerFailure".equals(mode))
        {
            cause = new ExecutionException(new IOException("Reader failed"));
        }
        else if ("interrupted".equals(mode))
        {
            cause = new InterruptedException("Reader interrupted");
        }
        else
        {
            cause = new TimeoutException("Reader stalled");
        }
        when(output.get(anyLong(), eq(TimeUnit.NANOSECONDS))).thenThrow(cause);
        when(output.isDone()).thenReturn("readerFailure".equals(mode));
        final AtomicReference<Path> original = new AtomicReference<>();
        final AtomicReference<BrokerClassResources> owner = new AtomicReference<>();
        final AtomicBoolean interruptedAfterShutdown = new AtomicBoolean();
        PassingCase._broker = context ->
        {
            final BrokerClassResources resources = new BrokerClassResources(PassingCase.class, context);
            final ExtensionContext.Store store = context.getStore(ExtensionContext.Namespace.create(PassingCase.class));
            // Observe shutdown's interrupt status before JUnit restores the execution thread.
            store.put("interrupt-status", (AutoCloseable) () ->
                    interruptedAfterShutdown.set(Thread.currentThread().isInterrupted()));
            store.put(BrokerClassResources.class, resources);
            owner.set(resources);
            resources.attach(_admin);
            resources.start();
        };
        PassingCase._test = () ->
        {
            assertEquals(5672, _admin.getBrokerAddress(BrokerAdmin.PortType.AMQP).getPort());
            original.set(Files.writeString(_workDirectory.resolve("original-store-data"), "diagnostic evidence"));
        };
        try (final MockedStatic<Executors> executors = mockStatic(Executors.class);
             final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            executors.when(() -> Executors.newFixedThreadPool(eq(1), any(ThreadFactory.class))).thenReturn(executor);
            final EngineExecutionResults results = assertTimeout(Duration.ofSeconds(2),
                    () -> EngineTestKit.engine("junit-jupiter").selectors(selectClass(PassingCase.class)).execute());
            assertEquals("interrupted".equals(mode), interruptedAfterShutdown.get());
            Thread.interrupted();
            results.testEvents().assertStatistics(statistics -> statistics.succeeded(1).failed(0));
            results.containerEvents().assertStatistics(statistics -> statistics.failed(1));
            final Throwable classFailure = results.containerEvents().failed().stream().findFirst().orElseThrow()
                    .getPayload(TestExecutionResult.class).orElseThrow().getThrowable().orElseThrow();
            final BrokerAdminException failure = assertInstanceOf(BrokerAdminException.class, classFailure.getCause());
            assertTrue(failure.getMessage().contains("broker output"));
            assertSame(cause, failure.getCause());
            assertTrue(owner.get().isRetained());
            assertEquals("diagnostic evidence", Files.readString(original.get()));
            verify(_processHandle).destroy();
            verify(_processHandle, never()).destroyForcibly();
            verify(_process).waitFor(anyLong(), eq(TimeUnit.NANOSECONDS));
            if ("readerFailure".equals(mode))
            {
                verify(output, never()).cancel(true);
            }
            else
            {
                verify(output).cancel(true);
            }
            verify(executor).shutdown();
            _admin.close();
            verify(_process).waitFor(anyLong(), eq(TimeUnit.NANOSECONDS));
        }
        finally
        {
            Thread.interrupted();
            PassingCase._broker = null;
            PassingCase._test = null;
        }
    }

    @Test
    void testReaderIoFailureFailsClassAfterPassingTest() throws Exception
    {
        System.setProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_SPAWN_BROKER_STARTUP_TIME, "5000");
        final String startup = "BRK-1017 : Process : PID : 1234567890\n" +
                "BRK-1002 : Starting : Listening on TCP port 5672\nBRK-1004 : Qpid Broker Ready\n";
        final IOException readFailure = new IOException("Reader failed after broker startup");
        final CountDownLatch readerWaiting = new CountDownLatch(1);
        final CountDownLatch failRead = new CountDownLatch(1);
        final InputStream failingStream = new InputStream()
        {
            @Override
            public int read() throws IOException
            {
                readerWaiting.countDown();
                try
                {
                    if (!failRead.await(5, TimeUnit.SECONDS))
                    {
                        throw new IOException("Test did not release the reader");
                    }
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
                throw readFailure;
            }
        };
        when(_process.getInputStream()).thenReturn(new SequenceInputStream(
                new ByteArrayInputStream(startup.getBytes(StandardCharsets.UTF_8)), failingStream));
        when(_process.exitValue()).thenThrow(new IllegalThreadStateException()).thenReturn(0);
        final AtomicReference<Path> original = new AtomicReference<>();
        final AtomicReference<BrokerClassResources> owner = new AtomicReference<>();
        PassingCase._broker = context ->
        {
            final BrokerClassResources resources = new BrokerClassResources(PassingCase.class, context);
            context.getStore(ExtensionContext.Namespace.create(PassingCase.class))
                    .put(BrokerClassResources.class, resources);
            owner.set(resources);
            resources.attach(_admin);
            resources.start();
        };
        PassingCase._test = () ->
        {
            assertEquals(5672, _admin.getBrokerAddress(BrokerAdmin.PortType.AMQP).getPort());
            original.set(Files.writeString(_workDirectory.resolve("original-store-data"), "diagnostic evidence"));
            assertTrue(readerWaiting.await(5, TimeUnit.SECONDS));
            failRead.countDown();
        };
        try (final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            final EngineExecutionResults results = assertTimeout(Duration.ofSeconds(10),
                    () -> EngineTestKit.engine("junit-jupiter").selectors(selectClass(PassingCase.class)).execute());
            results.testEvents().assertStatistics(statistics -> statistics.succeeded(1).failed(0));
            results.containerEvents().assertStatistics(statistics -> statistics.failed(1));
            final Throwable classFailure = results.containerEvents().failed().stream().findFirst().orElseThrow()
                    .getPayload(TestExecutionResult.class).orElseThrow().getThrowable().orElseThrow();
            final BrokerAdminException failure = assertInstanceOf(BrokerAdminException.class, classFailure.getCause());
            final ExecutionException outputFailure = assertInstanceOf(ExecutionException.class, failure.getCause());
            assertSame(readFailure, assertInstanceOf(BrokerAdminException.class, outputFailure.getCause()).getCause());
            assertTrue(owner.get().isRetained());
            assertEquals("diagnostic evidence", Files.readString(original.get()));
            verify(_processHandle).destroy();
            verify(_processHandle, never()).destroyForcibly();
            _admin.close();
            verify(_process).waitFor(anyLong(), eq(TimeUnit.NANOSECONDS));
        }
        finally
        {
            failRead.countDown();
            PassingCase._broker = null;
            PassingCase._test = null;
        }
    }

    @Test
    void testOutputIncludesLinesAfterErrorAndStoppedMarkers()
    {
        final String output = "Error: startup failed\nCaused by: test failure\n" +
                "BRK-1005 : Stopped\nFinal diagnostic line\n";
        when(_process.getInputStream()).thenReturn(new ByteArrayInputStream(output.getBytes(StandardCharsets.UTF_8)));
        final Logger logger = (Logger) LoggerFactory.getLogger(SpawnBrokerAdmin.class.getName() +
                "$BrokerSystemOutputHandler");
        final ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        try (final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(null))
        {
            assertThrows(BrokerAdminException.class, () -> _admin.beforeTestClass(getClass()));
            assertEquals(List.of("Error: startup failed", "Caused by: test failure", "BRK-1005 : Stopped",
                    "Final diagnostic line"), appender.list.stream().map(ILoggingEvent::getFormattedMessage).toList());
        }
        finally
        {
            logger.detachAppender(appender);
            appender.stop();
        }
    }

    @Test
    void testCleanupCanBeDisabled()
    {
        setTestSystemProperty("broker.clean.between.tests", "false");
        try (final MockedConstruction<ProcessBuilder> builders = mockProcessBuilder(new IOException("Cannot start")))
        {
            assertThrows(BrokerAdminException.class, () -> _admin.beforeTestClass(getClass()));
            assertTrue(Files.exists(_workDirectory.resolve("initial-configuration.json")));
        }
    }

    private MockedConstruction<ProcessBuilder> mockProcessBuilder(final IOException startFailure)
    {
        return mockProcessBuilder(startFailure, () -> { });
    }

    private MockedConstruction<ProcessBuilder> mockProcessBuilder(final IOException startFailure,
                                                                  final Runnable afterStart)
    {
        return mockConstruction(ProcessBuilder.class, (builder, context) ->
        {
            final List<String> command = Arrays.asList((String[]) context.arguments().get(0));
            if ("taskkill".equals(command.get(0)))
            {
                final Process killer = mock();
                when(killer.waitFor(anyLong(), eq(TimeUnit.NANOSECONDS))).thenReturn(true);
                when(builder.redirectOutput(any(ProcessBuilder.Redirect.class))).thenReturn(builder);
                when(builder.redirectError(any(ProcessBuilder.Redirect.class))).thenReturn(builder);
                when(builder.start()).thenReturn(killer);
                return;
            }
            _workDirectory = Path.of(command.get(command.indexOf("--initial-config-path") + 1)).getParent();
            when(builder.environment()).thenReturn(new HashMap<>());
            if (startFailure == null)
            {
                when(builder.start()).thenAnswer(invocation ->
                {
                    afterStart.run();
                    return _process;
                });
            }
            else
            {
                when(builder.start()).thenThrow(startFailure);
            }
        });
    }

    public static class PassingCase
    {
        @RegisterExtension
        static BeforeAllCallback _broker;

        private static Executable _test;

        @Test
        void testBody() throws Throwable
        {
            _test.execute();
        }
    }
}
