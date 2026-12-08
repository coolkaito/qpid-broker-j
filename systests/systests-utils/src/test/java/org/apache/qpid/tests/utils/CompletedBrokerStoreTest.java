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
package org.apache.qpid.tests.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;

import java.io.File;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Principal;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import javax.security.auth.Subject;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.testkit.engine.EngineExecutionResults;
import org.junit.platform.testkit.engine.EngineTestKit;
import org.mockito.MockedConstruction;

import org.apache.qpid.server.SystemLauncher;
import org.apache.qpid.server.configuration.updater.TaskExecutor;
import org.apache.qpid.server.model.ConfiguredObject;
import org.apache.qpid.server.model.State;
import org.apache.qpid.server.model.VirtualHost;
import org.apache.qpid.server.model.VirtualHostNode;
import org.apache.qpid.server.security.SubjectExecutionContext;
import org.apache.qpid.server.store.FileBasedSettings;
import org.apache.qpid.server.virtualhostnode.AbstractVirtualHostNode;
import org.apache.qpid.test.utils.QpidUnitTestExtension;
import org.apache.qpid.test.utils.SystemPropertySetter;
import org.apache.qpid.test.utils.TestFileUtils;

@ExtendWith(QpidUnitTestExtension.class)
class CompletedBrokerStoreTest
{
    private static final List<Invocation> INVOCATIONS = new ArrayList<>();
    private static String _mode;
    private static Path _workDirectory;

    private final SystemPropertySetter _properties = new SystemPropertySetter();

    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    private Path _directory;

    @AfterEach
    void restoreProperties()
    {
        _properties.afterEach();
    }

    @ParameterizedTest
    @CsvSource({"success,false", "afterAllFailure,false", "testFailure,false",
                "success,true", "afterAllFailure,true", "testFailure,true", "stopped,false", "stopped,true",
                "stoppedThroughManagement,false", "afterAllFailureStopped,false", "replacedThenStopped,false",
                "changedThenStopped,false"})
    void testCompletedStoresFollowClassOutcome(final String mode, final boolean combined) throws Exception
    {
        _mode = mode;
        INVOCATIONS.clear();
        _workDirectory = null;
        _properties.setSystemProperty("broker.clean.between.tests", "true");
        _properties.setSystemProperty("qpid.test.messageStoreRoot",
                Files.createDirectories(_directory.resolve("messages")).toString().replace(File.separatorChar, '/'));
        _properties.setSystemProperty("virtualhostnode.type", combined ? "DERBY" : "JSON");
        _properties.setSystemProperty("virtualhostnode.context.blueprint", combined ? "{\"type\":\"ProvidedStore\"}" :
                "{\"type\":\"DERBY\",\"storePath\":\"${qpid.test.messageStoreRoot}/${this:name}\"}");
        final Thread.UncaughtExceptionHandler handler = Thread.getDefaultUncaughtExceptionHandler();
        final EmbeddedBrokerPerClassAdminImpl admin = new RecordingAdmin();
        try (final MockedConstruction<BrokerAdminFactory> factories = mockConstruction(BrokerAdminFactory.class,
                (factory, context) -> when(factory.createInstance(anyString())).thenReturn(admin)))
        {
            final EngineExecutionResults results = EngineTestKit.engine("junit-jupiter")
                    .selectors(selectClass(CompletedStoreCase.class)).execute();
            results.testEvents().assertStatistics(statistics -> statistics.started(2)
                    .succeeded(methodFailure() ? 1 : 2).failed(methodFailure() ? 1 : 0));
            results.containerEvents().assertStatistics(statistics ->
                    statistics.failed(classFailure() ? 1 : 0));
            if (classFailure())
            {
                final Throwable failure = results.containerEvents().failed().stream().findFirst().orElseThrow()
                        .getPayload(TestExecutionResult.class).orElseThrow().getThrowable().orElseThrow();
                assertEquals("Deliberate failure after both invocations have completed", failure.getMessage());
            }
        }
        finally
        {
            Thread.setDefaultUncaughtExceptionHandler(handler);
        }
        assertEquals(2, INVOCATIONS.size());
        for (final Invocation invocation : INVOCATIONS)
        {
            assertFalse(invocation.executor().isRunning(), "Class shutdown must also close retained nodes");
        }
        assertEquals(methodFailure() || classFailure(), Files.exists(_workDirectory));
        if (methodFailure() || classFailure())
        {
            for (int i = 0; i < INVOCATIONS.size(); i++)
            {
                verifyOriginal(INVOCATIONS.get(i));
            }
            assertTrue(_workDirectory.toAbsolutePath().normalize()
                    .startsWith(Path.of(System.getProperty("java.io.tmpdir")).toAbsolutePath().normalize()));
            TestFileUtils.deleteRecursively(_workDirectory);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "true,true"})
    void testMemoryRestartWithoutVirtualHost(final boolean separateStore, final boolean changeContext) throws Exception
    {
        _properties.setSystemProperty("broker.clean.between.tests", "true");
        _properties.setSystemProperty("profile", "java-mms.1-0");
        _properties.setSystemProperty("qpid.initialConfigurationLocation",
                "classpath:config-retained-invocations.json");
        _properties.setSystemProperty("qpid.test.messageStoreRoot",
                Files.createDirectories(_directory.resolve("messages")).toString().replace(File.separatorChar, '/'));
        _properties.setSystemProperty("virtualhostnode.type", "Memory");
        _properties.setSystemProperty("virtualhostnode.context.blueprint", separateStore ?
                "{\"type\":\"DERBY\",\"storePath\":\"${qpid.test.messageStoreRoot}/${this:name}\"}" :
                "{\"type\":\"ProvidedStore\"}");
        final Thread.UncaughtExceptionHandler handler = Thread.getDefaultUncaughtExceptionHandler();
        final RecordingAdmin admin = new RecordingAdmin();
        final Method method = getClass().getDeclaredMethod("testMemoryRestartWithoutVirtualHost",
                boolean.class, boolean.class);
        final Path workDirectory;
        boolean verified = false;
        try
        {
            admin.beforeTestClass(getClass());
            workDirectory = Path.of((String) field(admin, "_currentWorkDirectory"));
            admin.beforeTestMethod(getClass(), method);
            final VirtualHostNode<?> node = admin.node();
            final TaskExecutor executor = ((AbstractVirtualHostNode<?>) node).getChildExecutor();
            final Path messages = separateStore ?
                    node.getVirtualHost().getMessageStore().getStoreLocationAsFile().toPath().toRealPath() : null;
            admin.createQueue("restartQueue");
            admin.runAsSystem(node::stop);
            if (changeContext)
            {
                admin.runAsSystem(() ->
                {
                    final Map<String, Object> context = new HashMap<>(node.getContext());
                    context.put("changed.after.stop", true);
                    node.setAttributes(Map.of(ConfiguredObject.CONTEXT, context));
                });
            }
            admin.restart().get(10, TimeUnit.SECONDS);
            assertEquals(State.ACTIVE, node.getState());
            assertNull(node.getVirtualHost(), "The memory configuration store loses its contents on restart");
            admin.afterTestMethod(getClass(), method);
            assertEquals(State.STOPPED, node.getState());
            assertFalse(executor.isRunning(), "Closing must release the configuration executor");
            if (separateStore)
            {
                assertTrue(Files.exists(messages), "Original message stores remain until class completion");
            }
            verified = true;
        }
        finally
        {
            if (!verified)
            {
                admin.preserveTestArtifacts();
            }
            try
            {
                admin.afterTestClass(getClass());
            }
            finally
            {
                Thread.setDefaultUncaughtExceptionHandler(handler);
            }
        }
        assertFalse(Files.exists(workDirectory));

    }

    private static boolean methodFailure()
    {
        return "testFailure".equals(_mode);
    }

    private static boolean classFailure()
    {
        return "afterAllFailure".equals(_mode) || "afterAllFailureStopped".equals(_mode);
    }

    private static void verifyOriginal(final Invocation invocation) throws Exception
    {
        assertTrue(Files.exists(invocation.configuration()));
        assertTrue(Files.exists(invocation.messages()));
        if (!invocation.configuration().equals(invocation.messages()))
        {
            assertTrue(Files.readString(invocation.configuration().resolve(invocation.name() + ".json"))
                    .contains("diagnosticQueue"));
        }
        final String url = "jdbc:derby:" + invocation.messages().resolve(invocation.name());
        try (final Connection connection = DriverManager.getConnection(url);
             final ResultSet tables = connection.getMetaData().getTables(null, null, "QPID_%", null))
        {
            assertTrue(tables.next(), "The original closed message store must be a readable database");
        }
        final SQLException shutdown = assertThrows(SQLException.class,
                () -> DriverManager.getConnection(url + ";shutdown=true"));
        assertEquals("08006", shutdown.getSQLState());
    }

    private static Object field(final EmbeddedBrokerPerClassAdminImpl admin, final String name) throws Exception
    {
        final Field field = EmbeddedBrokerPerClassAdminImpl.class.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(admin);
    }

    private record Invocation(String name, VirtualHostNode<?> node, TaskExecutor executor,
                              Path configuration, Path messages)
    {
    }

    private static class RecordingAdmin extends EmbeddedBrokerPerClassAdminImpl
    {
        @Override
        public void beforeTestClass(final Class testClass)
        {
            super.beforeTestClass(testClass);
            registerArtifactDirectory(Path.of(System.getProperty("qpid.test.messageStoreRoot")));
        }

        private VirtualHostNode<?> node() throws Exception
        {
            return (VirtualHostNode<?>) field(this, "_currentVirtualHostNode");
        }

        private void runAsSystem(final Runnable action) throws Exception
        {
            final Principal principal = ((SystemLauncher) field(this, "_systemLauncher")).getSystemPrincipal();
            SubjectExecutionContext.withSubjectUnchecked(new Subject(true, Set.of(principal), Set.of(), Set.of()), () ->
            {
                action.run();
                return null;
            });
        }

        private void recordInvocation()
        {
            try
            {
                _workDirectory = Path.of((String) field(this, "_currentWorkDirectory"));
                final VirtualHostNode<?> node = node();
                final Invocation invocation = new Invocation(node.getName(), node,
                        ((AbstractVirtualHostNode<?>) node).getChildExecutor(),
                        Path.of(((FileBasedSettings) node).getStorePath()).toRealPath(),
                        node.getVirtualHost().getMessageStore().getStoreLocationAsFile().toPath().toRealPath());
                INVOCATIONS.add(invocation);
            }
            catch (Exception e)
            {
                throw new AssertionError("Cannot record the invocation's stores", e);
            }
        }
    }

    @ConfigItem(name = "profile", value = "java-dby.1-0", jvm = true)
    @ConfigItem(name = "qpid.initialConfigurationLocation", value = "classpath:config-retained-invocations.json",
                jvm = true)
    public static class CompletedStoreCase extends BrokerAdminUsingTestBase
    {
        @ParameterizedTest
        @ValueSource(ints = {1, 2})
        void testRepeatedMethod(final int invocation) throws Exception
        {
            final RecordingAdmin admin = (RecordingAdmin) getBrokerAdmin();
            final VirtualHostNode<?> node = admin.node();
            if ("replacedThenStopped".equals(_mode) || "changedThenStopped".equals(_mode))
            {
                final VirtualHost<?> previous = node.getVirtualHost();
                final Path previousStore = previous.getMessageStore().getStoreLocationAsFile().toPath();
                final String store = Path.of(System.getProperty("qpid.test.messageStoreRoot"))
                        .resolve("changed-" + node.getName()).toString();
                admin.runAsSystem(() ->
                {
                    if ("replacedThenStopped".equals(_mode))
                    {
                        previous.delete();
                        node.createChild(VirtualHost.class,
                                Map.of("name", node.getName(), "type", "DERBY", "storePath", store));
                    }
                    else
                    {
                        previous.setAttributes(Map.of(ConfiguredObject.DESIRED_STATE, State.STOPPED));
                        previous.setAttributes(Map.of("storePath", store));
                        previous.setAttributes(Map.of(ConfiguredObject.DESIRED_STATE, State.ACTIVE));
                    }
                });
                if (Files.exists(previousStore))
                {
                    assertTrue(previousStore.toRealPath().startsWith(
                            Path.of(System.getProperty("qpid.test.messageStoreRoot")).toRealPath()));
                    TestFileUtils.deleteRecursively(previousStore);
                }
            }
            getBrokerAdmin().createQueue("diagnosticQueue");
            getBrokerAdmin().putMessageOnQueue("diagnosticQueue", "diagnostic " + invocation);
            assertEquals(1, getBrokerAdmin().getQueueDepthMessages("diagnosticQueue"));
            admin.recordInvocation();
            if (Set.of("stopped", "stoppedThroughManagement", "afterAllFailureStopped", "replacedThenStopped",
                    "changedThenStopped").contains(_mode))
            {
                admin.runAsSystem(() ->
                {
                    if ("stoppedThroughManagement".equals(_mode))
                    {
                        node.setAttributes(Map.of(ConfiguredObject.DESIRED_STATE, "STOPPED"));
                    }
                    else
                    {
                        node.stop();
                    }
                });
            }
            if (methodFailure() && invocation == 1)
            {
                fail("Deliberate invocation failure");
            }
        }

        @AfterAll
        void afterAll() throws Exception
        {
            for (int i = 0; i < INVOCATIONS.size(); i++)
            {
                final Invocation invocation = INVOCATIONS.get(i);
                assertEquals(State.STOPPED, invocation.node().getState());
                assertFalse(invocation.executor().isRunning(), "Closing must release the configuration executor");
                verifyOriginal(invocation);
            }
            if (classFailure())
            {
                fail("Deliberate failure after both invocations have completed");
            }
        }
    }
}
