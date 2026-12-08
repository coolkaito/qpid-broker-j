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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import org.apache.qpid.test.utils.UnitTestBase;

class SpawnBrokerAdminProcessOutputTest extends UnitTestBase
{
    private static final String FINAL_LINE_ONE = "Final shutdown diagnostic one";
    private static final String FINAL_LINE_TWO = "Final shutdown diagnostic two";
    private static final String SHUTDOWN_STARTED = "Entered child shutdown hook";

    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    private Path _directory;

    @Test
    @EnabledOnOs(OS.LINUX)
    void testGracefulShutdownPreservesOutputWrittenByRealProcess() throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "true");
        setTestSystemProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_SPAWN_BROKER_STARTUP_TIME, "10000");
        setTestSystemProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_SPAWN_BROKER_SHUTDOWN_TIME, "10000");
        final Path shutdownStarted = _directory.resolve("shutdown-started");
        final Path releaseShutdown = _directory.resolve("release-shutdown");
        final Path testClasses = Path.of(getClass().getProtectionDomain().getCodeSource().getLocation().toURI());
        final SpawnBrokerAdmin admin = new SpawnBrokerAdmin()
        {
            @Override
            ProcessBuilder createBrokerProcessBuilder(final String workDirectory, final Class testClass)
            {
                return new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp", testClasses.toString(), ShutdownProcess.class.getName(), shutdownStarted.toString(),
                        releaseShutdown.toString());
            }
        };
        final AtomicReference<Thread> shutdownThread = new AtomicReference<>();
        final ExecutorService executor = Executors.newSingleThreadExecutor(task ->
        {
            final Thread thread = new Thread(task, "test-broker-shutdown");
            shutdownThread.set(thread);
            return thread;
        });
        final Logger logger = (Logger) LoggerFactory.getLogger(SpawnBrokerAdmin.class.getName() +
                "$BrokerSystemOutputHandler");
        final ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        Future<?> shutdown = null;
        try
        {
            admin.beforeTestClass(getClass());
            shutdown = executor.submit(admin::close);
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while ((!Files.exists(shutdownStarted) || shutdownThread.get() == null ||
                    shutdownThread.get().getState() != Thread.State.TIMED_WAITING) && System.nanoTime() < deadline)
            {
                Thread.sleep(10);
            }
            assertTrue(Files.exists(shutdownStarted), "The child must receive the graceful termination request");
            assertTrue(shutdownThread.get().getState() == Thread.State.TIMED_WAITING,
                    "Wait until the termination request returns and shutdown is awaiting the child's exit");
            Files.writeString(releaseShutdown, "release");
            shutdown.get(15, TimeUnit.SECONDS);

            final List<String> output = appender.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
            assertTrue(output.contains(FINAL_LINE_ONE), "The first shutdown diagnostic must reach the test log");
            assertTrue(output.contains(FINAL_LINE_TWO), "The last shutdown diagnostic must reach the test log");
        }
        finally
        {
            Files.writeString(releaseShutdown, "release");
            try
            {
                if (shutdown == null)
                {
                    admin.close();
                }
                else
                {
                    shutdown.get(25, TimeUnit.SECONDS);
                }
            }
            finally
            {
                executor.shutdownNow();
                logger.detachAppender(appender);
                appender.stop();
            }
        }
    }

    @Test
    @EnabledOnOs(OS.LINUX)
    void testGracefulShutdownTimeoutReportsFailureAndPreservesOriginalFiles() throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "true");
        setTestSystemProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_SPAWN_BROKER_STARTUP_TIME, "10000");
        setTestSystemProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_SPAWN_BROKER_SHUTDOWN_TIME, "1000");
        final Path shutdownStarted = _directory.resolve("shutdown-started");
        final Path releaseShutdown = _directory.resolve("release-shutdown");
        final Path testClasses = Path.of(getClass().getProtectionDomain().getCodeSource().getLocation().toURI());
        final AtomicReference<Path> original = new AtomicReference<>();
        final SpawnBrokerAdmin admin = new SpawnBrokerAdmin()
        {
            @Override
            ProcessBuilder createBrokerProcessBuilder(final String workDirectory, final Class testClass)
                    throws IOException
            {
                original.set(Files.writeString(Path.of(workDirectory, "original-store-data"), "diagnostic evidence"));
                return new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp", testClasses.toString(), ShutdownProcess.class.getName(), shutdownStarted.toString(),
                        releaseShutdown.toString());
            }
        };
        final Logger logger = (Logger) LoggerFactory.getLogger(SpawnBrokerAdmin.class.getName() +
                "$BrokerSystemOutputHandler");
        final ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.addAppender(appender);
        boolean verified = false;
        try
        {
            admin.beforeTestClass(getClass());
            final BrokerAdminException failure = assertTimeout(Duration.ofSeconds(10),
                    () -> assertThrows(BrokerAdminException.class, admin::close));

            assertTrue(failure.getMessage().contains("forced termination"));
            final long pid = Long.parseLong(Files.readString(shutdownStarted));
            assertFalse(ProcessHandle.of(pid).map(ProcessHandle::isAlive).orElse(false), "The child must be reaped");
            assertEquals("diagnostic evidence", Files.readString(original.get()));
            assertTrue(appender.list.stream().map(ILoggingEvent::getFormattedMessage)
                    .anyMatch(SHUTDOWN_STARTED::equals), "Shutdown output must be drained before reporting failure");
            verified = true;
        }
        finally
        {
            if (!verified)
            {
                admin.preserveTestArtifacts();
            }
            Files.writeString(releaseShutdown, "release");
            try
            {
                admin.close();
            }
            finally
            {
                logger.detachAppender(appender);
                appender.stop();
            }
        }
    }

    public static class ShutdownProcess
    {
        public static void main(final String[] arguments) throws Exception
        {
            final Path shutdownStarted = Path.of(arguments[0]);
            final Path releaseShutdown = Path.of(arguments[1]);
            Runtime.getRuntime().addShutdownHook(new Thread(() ->
            {
                try
                {
                    Files.writeString(shutdownStarted, Long.toString(ProcessHandle.current().pid()));
                    System.out.println(SHUTDOWN_STARTED);
                    System.out.flush();
                    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                    while (!Files.exists(releaseShutdown) && System.nanoTime() < deadline)
                    {
                        Thread.sleep(10);
                    }
                    System.out.println(FINAL_LINE_ONE);
                    System.out.println(FINAL_LINE_TWO);
                    System.out.flush();
                }
                catch (Exception e)
                {
                    e.printStackTrace(System.err);
                }
            }, "test-child-shutdown-hook"));
            System.out.println("BRK-1017 : Process : PID : " + ProcessHandle.current().pid());
            System.out.println("BRK-1002 : Starting : Listening on TCP port 1");
            System.out.println("BRK-1004 : Qpid Broker Ready");
            System.out.flush();
            new CountDownLatch(1).await();
        }
    }
}
