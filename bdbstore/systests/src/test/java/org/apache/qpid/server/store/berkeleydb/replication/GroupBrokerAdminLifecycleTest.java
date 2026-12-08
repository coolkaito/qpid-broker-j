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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.qpid.systests.Utils.getAmqpManagementFacade;
import static org.apache.qpid.systests.Utils.getJmsProvider;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import javax.jms.Connection;
import javax.jms.Session;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.testkit.engine.EngineExecutionResults;
import org.junit.platform.testkit.engine.EngineTestKit;

import org.apache.qpid.server.virtualhostnode.berkeleydb.BDBHAVirtualHostNode;
import org.apache.qpid.systests.admin.SpawnBrokerAdmin;
import org.apache.qpid.test.utils.QpidUnitTestExtension;
import org.apache.qpid.test.utils.SystemPropertySetter;

@ExtendWith(QpidUnitTestExtension.class)
class GroupBrokerAdminLifecycleTest
{
    private static final List<Path> ORIGINAL_DATABASES = new ArrayList<>();
    private static final List<ShutdownMember> SHUTDOWN_MEMBERS = new ArrayList<>();

    @RegisterExtension
    static final SystemPropertySetter SYSTEM_PROPERTIES = new SystemPropertySetter();

    private static String _failurePhase;

    @Test
    @EnabledOnOs(OS.LINUX)
    void testForcedMemberShutdownRetainsEveryOriginalStore() throws Exception
    {
        SYSTEM_PROPERTIES.setSystemProperty("broker.clean.between.tests", "true");
        SYSTEM_PROPERTIES.setSystemProperty("virtualhostnode.type", "BDB");
        final SystemPropertySetter settings = new SystemPropertySetter();
        settings.setSystemProperty(SpawnBrokerAdmin.SYSTEST_PROPERTY_SPAWN_BROKER_SHUTDOWN_TIME, "1000");
        SHUTDOWN_MEMBERS.clear();
        try
        {
            final EngineExecutionResults results = EngineTestKit.engine("junit-jupiter")
                    .selectors(selectClass(ShutdownFailureCase.class)).execute();
            results.testEvents().assertStatistics(statistics -> statistics.succeeded(1).failed(0));
            results.containerEvents().assertStatistics(statistics -> statistics.failed(1));
            final Throwable failure = results.containerEvents().failed().stream().findFirst().orElseThrow()
                    .getPayload(TestExecutionResult.class).orElseThrow().getThrowable().orElseThrow();
            final List<String> causes = new ArrayList<>();
            for (Throwable cause = failure; cause != null; cause = cause.getCause())
            {
                causes.add(cause.getMessage());
            }
            assertTrue(causes.stream().anyMatch(message -> message != null && message.contains("forced termination")));
            assertEquals(2, SHUTDOWN_MEMBERS.size());
            for (final ShutdownMember member : SHUTDOWN_MEMBERS)
            {
                assertFalse(member.process().isAlive(), "Every member must terminate before final cleanup");
                assertTrue(Files.exists(member.database()),
                        "A peer's shutdown failure must preserve " + member.database());
            }
        }
        finally
        {
            settings.afterEach();
            for (final ShutdownMember member : SHUTDOWN_MEMBERS)
            {
                if (member.process().isAlive())
                {
                    member.process().destroyForcibly();
                    member.process().onExit().get(5, TimeUnit.SECONDS);
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"test", "afterAll", "success"})
    void testJUnitFailuresRetainOriginalStores(final String phase)
    {
        SYSTEM_PROPERTIES.setSystemProperty("broker.clean.between.tests", "true");
        SYSTEM_PROPERTIES.setSystemProperty("virtualhostnode.type", "BDB");
        _failurePhase = phase;
        ORIGINAL_DATABASES.clear();

        final EngineExecutionResults results = EngineTestKit.engine("junit-jupiter")
                .selectors(selectClass(JunitLifecycleCase.class)).execute();

        results.testEvents().assertStatistics(statistics -> statistics.started(2)
                .failed("test".equals(phase) ? 1 : 0).succeeded("test".equals(phase) ? 1 : 2));
        results.containerEvents().assertStatistics(statistics -> statistics.failed("afterAll".equals(phase) ? 1 : 0));
        if (!"success".equals(phase))
        {
            final Throwable failure = ("test".equals(phase) ? results.testEvents() : results.containerEvents())
                    .failed().stream().findFirst().orElseThrow().getPayload(TestExecutionResult.class)
                    .orElseThrow().getThrowable().orElseThrow();
            assertEquals("test".equals(phase) ? "Deliberate assertion failure" : "Deliberate @AfterAll failure",
                    failure.getMessage());
        }
        assertEquals(4, ORIGINAL_DATABASES.size(), "Both invocations must have created two real member stores");
        for (final Path database : ORIGINAL_DATABASES)
        {
            assertEquals(!"success".equals(phase), Files.exists(database),
                    "Original database retention after class completion: " + database);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testConsecutiveInvocationsStopMembersAndRetainOriginalStores(final int members) throws Exception
    {
        SYSTEM_PROPERTIES.setSystemProperty("broker.clean.between.tests", "true");
        final Class<?> fixture = members == 2 ? TwoMembers.class : ThreeMembers.class;
        final Method method = fixture.getMethod("fixture");
        final GroupBrokerAdmin group = new GroupBrokerAdmin();
        final List<Member> completed = new ArrayList<>();
        final Set<String> names = new HashSet<>();
        final Set<Path> stores = new HashSet<>();
        boolean verified = false;
        try
        {
            group.beforeTestClass(fixture);
            for (int invocation = 0; invocation < 2; invocation++)
            {
                group.beforeTestMethod(fixture, method);
                for (final int port : group.getGroupAmqpPorts())
                {
                    final Map<String, Object> attributes = group.getNodeAttributes(port);
                    final String name = (String) attributes.get(BDBHAVirtualHostNode.NAME);
                    final Path store = Path.of((String) attributes.get(BDBHAVirtualHostNode.STORE_PATH));
                    assertTrue(names.add(name), "Each invocation needs new member names even if ports are reused");
                    assertTrue(stores.add(store), "A later invocation must not reopen an earlier invocation's store");
                    completed.add(new Member(port, name, store));
                }
                group.afterTestMethod(fixture, method);
                group.afterTestMethod(fixture, method);
                for (final Member member : completed)
                {
                    final Map<String, Object> attributes = readStoppedMember(member);
                    assertEquals("STOPPED", attributes.get("state"));
                    assertEquals(Boolean.FALSE, attributes.get("defaultVirtualHostNode"));
                    assertTrue(Files.isDirectory(member.store()), "Original stores must remain until class shutdown");
                    try (final Stream<Path> files = Files.list(member.store()))
                    {
                        assertTrue(files.anyMatch(path -> path.getFileName().toString().endsWith(".jdb")));
                    }
                }
            }
            verified = true;
        }
        finally
        {
            if (!verified)
            {
                group.preserveTestArtifacts();
            }
            group.afterTestClass(fixture);
        }
        for (final Member member : completed)
        {
            assertFalse(Files.exists(member.store()),
                    "A successful class must delete its stores after broker shutdown");
        }
    }

    private Map<String, Object> readStoppedMember(final Member member) throws Exception
    {
        final Connection connection = getJmsProvider().getConnectionBuilder().setHost("127.0.0.1")
                .setPort(member.port()).setVirtualHost("$management").setUsername("admin").setPassword("admin").build();
        try
        {
            connection.start();
            final Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            try
            {
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                String threads;
                do
                {
                    final byte[] output = (byte[]) getAmqpManagementFacade().performOperationUsingAmqpManagement(
                            "", "findThreadStackTraces", session, "org.apache.qpid.Broker",
                            Map.of("threadNameFindExpression", "^VirtualHostNode-.*-Config$"));
                    threads = new String(output, UTF_8);
                    if (threads.contains("\"VirtualHostNode-"))
                    {
                        Thread.sleep(10);
                    }
                }
                while (threads.contains("\"VirtualHostNode-") && System.nanoTime() < deadline);
                assertFalse(threads.contains("\"VirtualHostNode-"),
                        "Completed invocations must release every member's configuration threads: " + threads);
                return getAmqpManagementFacade().readEntityUsingAmqpManagement(session,
                        "org.apache.qpid.VirtualHostNode", member.name(), false);
            }
            finally
            {
                session.close();
            }
        }
        finally
        {
            connection.close();
        }
    }

    private record Member(int port, String name, Path store)
    {
    }

    private record ShutdownMember(Path database, ProcessHandle process)
    {
    }

    @GroupConfig(numberOfNodes = 2)
    @EnabledOnOs(OS.LINUX)
    public static class ShutdownFailureCase extends GroupJmsTestBase
    {
        @Test
        public void exercise() throws Exception
        {
            for (final int port : getBrokerAdmin().getGroupAmqpPorts())
            {
                final Map<String, Object> attributes = getBrokerAdmin().getNodeAttributes(port);
                final Path store = Path.of((String) attributes.get(BDBHAVirtualHostNode.STORE_PATH));
                final Path workDirectory = store.getParent().getParent();
                final ProcessHandle process;
                try (final Stream<ProcessHandle> children = ProcessHandle.current().children())
                {
                    process = children.filter(child -> Arrays.asList(child.info().arguments().orElse(new String[0]))
                            .contains("qpid.work_dir=" + workDirectory)).findFirst().orElseThrow();
                }
                try (final Stream<Path> paths = Files.list(store))
                {
                    final Path database = paths.filter(path -> path.getFileName().toString().endsWith(".jdb"))
                            .findFirst().orElseThrow();
                    assertTrue(Files.size(database) > 0);
                    SHUTDOWN_MEMBERS.add(new ShutdownMember(database, process));
                }
            }
        }

        @AfterAll
        public static void pauseOneMember() throws Exception
        {
            final Process helper = new ProcessBuilder("/bin/kill", "-STOP",
                    Long.toString(SHUTDOWN_MEMBERS.get(0).process().pid()))
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD).redirectError(ProcessBuilder.Redirect.DISCARD)
                    .start();
            try
            {
                assertTrue(helper.waitFor(5, TimeUnit.SECONDS), "Pausing the owned test process must finish promptly");
                assertEquals(0, helper.exitValue());
            }
            finally
            {
                if (helper.isAlive())
                {
                    helper.destroyForcibly();
                }
            }
        }
    }

    @GroupConfig(numberOfNodes = 2)
    @TestMethodOrder(MethodOrderer.OrderAnnotation.class)
    public static class JunitLifecycleCase extends GroupJmsTestBase
    {
        @Test
        @Order(1)
        public void first() throws Exception
        {
            rememberOriginalDatabases();
            if ("test".equals(_failurePhase))
            {
                fail("Deliberate assertion failure");
            }
        }

        @Test
        @Order(2)
        public void second() throws Exception
        {
            rememberOriginalDatabases();
        }

        private void rememberOriginalDatabases() throws Exception
        {
            for (final int port : getBrokerAdmin().getGroupAmqpPorts())
            {
                final Map<String, Object> attributes = getBrokerAdmin().getNodeAttributes(port);
                final Path store = Path.of((String) attributes.get(BDBHAVirtualHostNode.STORE_PATH));
                try (final Stream<Path> paths = Files.list(store))
                {
                    final Path database = paths.filter(path -> path.getFileName().toString().endsWith(".jdb"))
                            .findFirst().orElseThrow();
                    assertTrue(Files.size(database) > 0);
                    ORIGINAL_DATABASES.add(database);
                }
            }
        }

        @AfterAll
        public static void afterAll()
        {
            for (final Path database : ORIGINAL_DATABASES)
            {
                assertTrue(Files.exists(database), "Earlier invocations' originals must survive until class cleanup");
            }
            if ("afterAll".equals(_failurePhase))
            {
                fail("Deliberate @AfterAll failure");
            }
        }
    }

    @GroupConfig(numberOfNodes = 2)
    public static class TwoMembers
    {
        public void fixture()
        {
        }
    }

    @GroupConfig(numberOfNodes = 3)
    public static class ThreeMembers
    {
        public void fixture()
        {
        }
    }
}
