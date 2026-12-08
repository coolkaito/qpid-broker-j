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
package org.apache.qpid.systests.admin;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.StandardOpenOption.APPEND;
import static org.apache.qpid.systests.Utils.getAmqpManagementFacade;
import static org.apache.qpid.systests.Utils.getJmsProvider;
import static org.apache.qpid.systests.Utils.getReceiveTimeout;
import static org.apache.qpid.systests.admin.SpawnBrokerAdmin.SYSTEST_PROPERTY_BUILD_CLASSPATH_FILE;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.File;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.jms.Connection;
import javax.jms.DeliveryMode;
import javax.jms.Destination;
import javax.jms.JMSException;
import javax.jms.Message;
import javax.jms.MessageConsumer;
import javax.jms.MessageProducer;
import javax.jms.Session;
import javax.jms.TextMessage;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.opentest4j.TestAbortedException;
import tools.jackson.databind.ObjectMapper;

import org.apache.qpid.server.model.port.AmqpPort;
import org.apache.qpid.server.virtualhost.QueueManagingVirtualHost;
import org.apache.qpid.systests.AmqpManagementFacade;
import org.apache.qpid.test.utils.TestFileUtils;
import org.apache.qpid.test.utils.UnitTestBase;
import org.apache.qpid.tests.utils.BrokerAdmin;
import org.apache.qpid.tests.utils.BrokerAdminUsingTestBase;
import org.apache.qpid.tests.utils.RunBrokerAdmin;

public class SpawnBrokerAdminTest extends UnitTestBase
{
    @BeforeAll
    public static void appendLocalClassPath() throws Exception
    {
        String file = System.getProperty(SYSTEST_PROPERTY_BUILD_CLASSPATH_FILE);

        // append test classpath in order to locate logback configuration for spawn broker
        final String appendedClasspath = System.getProperty("path.separator")
                                         + System.getProperty("java.class.path");
        Files.write(new File(file).toPath(), appendedClasspath.getBytes(UTF_8), APPEND);
    }

    @Test
    public void beforeTestClass() throws Exception
    {
        withBroker(admin ->
        {
            admin.beforeTestClass(SpawnBrokerAdminTest.class);
            InetSocketAddress brokerAddress = admin.getBrokerAddress(BrokerAdmin.PortType.AMQP);
            Connection connection = getJmsProvider()
                    .getConnectionBuilder()
                    .setUsername(admin.getValidUsername())
                    .setPassword(admin.getValidPassword())
                    .setVirtualHost("$management")
                    .setHost(brokerAddress.getHostName())
                    .setPort(brokerAddress.getPort())
                    .build();
            try
            {
                assertThat(connection.createSession(false, Session.AUTO_ACKNOWLEDGE), is(notNullValue()));
            }
            finally
            {
                connection.close();
            }
        });
    }

    @Test
    public void beforeTestMethod() throws Exception
    {
        withBroker(admin ->
        {
            admin.beforeTestClass(SpawnBrokerAdminTest.class);
            admin.beforeTestMethod(SpawnBrokerAdminTest.class, getClass().getMethod("beforeTestMethod"));
            InetSocketAddress brokerAddress = admin.getBrokerAddress(BrokerAdmin.PortType.AMQP);
            Connection connection = getJmsProvider()
                    .getConnectionBuilder()
                    .setUsername(admin.getValidUsername())
                    .setPassword(admin.getValidPassword())
                    .setHost(brokerAddress.getHostName())
                    .setPort(brokerAddress.getPort())
                    .setVirtualHost(admin.getVirtualHostName())
                    .build();
            try
            {
                assertThat(connection.createSession(false, Session.AUTO_ACKNOWLEDGE), is(notNullValue()));
            }
            finally
            {
                connection.close();
            }
        });
    }

    @Test
    public void resourcePropertiesArePropagated() throws Exception
    {
        setTestSystemProperty(AmqpPort.PORT_AMQP_THREAD_POOL_SIZE, "5");
        setTestSystemProperty(AmqpPort.PORT_AMQP_NUMBER_OF_SELECTORS, "2");
        setTestSystemProperty(QueueManagingVirtualHost.VIRTUALHOST_CONNECTION_THREAD_POOL_SIZE, "6");
        setTestSystemProperty(QueueManagingVirtualHost.VIRTUALHOST_CONNECTION_THREAD_POOL_NUMBER_OF_SELECTORS, "3");

        withBroker(admin ->
        {
            admin.beforeTestClass(SpawnBrokerAdminTest.class);
            admin.beforeTestMethod(SpawnBrokerAdminTest.class, getClass().getMethod("resourcePropertiesArePropagated"));

            final Map<String, Object> portAttributes = admin.getAttributes(true, "AMQP", "org.apache.qpid.AmqpPort");
            final Map<String, Object> virtualHostAttributes = admin.getAttributes(false, admin.getVirtualHostName(),
                    "org.apache.qpid.VirtualHost");

            assertThat(((Number) portAttributes.get(AmqpPort.THREAD_POOL_SIZE)).intValue(), is(equalTo(5)));
            assertThat(((Number) portAttributes.get(AmqpPort.NUMBER_OF_SELECTORS)).intValue(), is(equalTo(2)));
            assertThat(((Number) virtualHostAttributes.get(
                    QueueManagingVirtualHost.CONNECTION_THREAD_POOL_SIZE)).intValue(), is(equalTo(6)));
            assertThat(((Number) virtualHostAttributes.get(QueueManagingVirtualHost.NUMBER_OF_SELECTORS)).intValue(),
                    is(equalTo(3)));
        });
    }

    @Test
    public void afterTestMethod() throws Exception
    {
        withBroker(admin ->
        {
            admin.beforeTestClass(SpawnBrokerAdminTest.class);
            admin.beforeTestMethod(SpawnBrokerAdminTest.class, getClass().getMethod("afterTestMethod"));
            final String virtualHostName = admin.getVirtualHostName();
            admin.afterTestMethod(SpawnBrokerAdminTest.class, getClass().getMethod("afterTestMethod"));
            InetSocketAddress brokerAddress = admin.getBrokerAddress(BrokerAdmin.PortType.AMQP);
            try
            {
                getJmsProvider()
                        .getConnectionBuilder()
                        .setUsername(admin.getValidUsername())
                        .setPassword(admin.getValidPassword())
                        .setHost(brokerAddress.getHostName())
                        .setPort(brokerAddress.getPort())
                        .setVirtualHost(virtualHostName)
                        .build();
                fail("Exception is expected");
            }
            catch (JMSException e)
            {
                // pass
            }
        });
    }

    @Test
    public void afterTestClass() throws Exception
    {
        SpawnBrokerAdmin admin = new SpawnBrokerAdmin();
        try
        {
            admin.beforeTestClass(SpawnBrokerAdminTest.class);
            admin.beforeTestMethod(SpawnBrokerAdminTest.class, getClass().getMethod("afterTestClass"));
            admin.afterTestMethod(SpawnBrokerAdminTest.class, getClass().getMethod("afterTestClass"));
            InetSocketAddress brokerAddress = admin.getBrokerAddress(BrokerAdmin.PortType.AMQP);
            admin.afterTestClass(SpawnBrokerAdmin.class);
            try
            {
                getJmsProvider()
                        .getConnectionBuilder()
                        .setUsername(admin.getValidUsername())
                        .setPassword(admin.getValidPassword())
                        .setHost(brokerAddress.getHostName())
                        .setPort(brokerAddress.getPort())
                        .setVirtualHost("$management")
                        .build();
                fail("Exception is expected");
            }
            catch (JMSException e)
            {
                // pass
            }
            finally
            {
                admin = null;
            }
        }
        finally
        {
            if (admin != null)
            {
                admin.preserveTestArtifacts();
                admin.close();
            }
        }
    }

    @Test
    public void repeatedMethodAfterFailure() throws Exception
    {
        final Set<Path> existingDirectories = findWorkDirectories();
        boolean verified = false;
        try
        {
            withBroker(admin ->
            {
                final Method method = getClass().getMethod("repeatedMethodAfterFailure");
                admin.beforeTestClass(getClass());
                admin.beforeTestMethod(getClass(), method);
                final String firstName = admin.getVirtualHostName();
                final Object firstStorePath = admin.getAttributes(true, firstName,
                        "org.apache.qpid.VirtualHostNode").get("storePath");
                admin.createQueue("invocationQueue");
                admin.putMessageOnQueue("invocationQueue", "first invocation");
                assertEquals(1, admin.getQueueDepthMessages("invocationQueue"));
                admin.preserveTestArtifacts();
                admin.afterTestMethod(getClass(), method);
                assertEquals("STOPPED", admin.getAttributes(true, firstName,
                        "org.apache.qpid.VirtualHostNode").get("state"));
                if (firstStorePath != null)
                {
                    assertTrue(Files.isDirectory(Path.of(firstStorePath.toString())));
                }

                admin.beforeTestMethod(getClass(), method);
                final String secondName = admin.getVirtualHostName();
                assertNotEquals(firstName, secondName);
                final Object secondStorePath = admin.getAttributes(true, secondName,
                        "org.apache.qpid.VirtualHostNode").get("storePath");
                if (firstStorePath != null)
                {
                    assertNotEquals(firstStorePath, secondStorePath);
                }
                admin.createQueue("invocationQueue");
                assertEquals(0, admin.getQueueDepthMessages("invocationQueue"));
                admin.putMessageOnQueue("invocationQueue", "second invocation");
                assertEquals(1, admin.getQueueDepthMessages("invocationQueue"));
                admin.afterTestMethod(getClass(), method);
                assertEquals("STOPPED", admin.getAttributes(true, secondName,
                        "org.apache.qpid.VirtualHostNode").get("state"));
                assertEquals("STOPPED", admin.getAttributes(true, firstName,
                        "org.apache.qpid.VirtualHostNode").get("state"));
            });
            verified = true;
        }
        finally
        {
            if (verified)
            {
                final Set<Path> directories = findWorkDirectories();
                directories.removeAll(existingDirectories);
                for (final Path directory : directories)
                {
                    TestFileUtils.deleteRecursively(directory);
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"success", "lateRetention", "stopped", "changedAfterStop", "hostStopped"})
    public void completedOriginalStores(final String mode) throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "true");
        setTestSystemProperty("virtualhostnode.type", "JSON");
        final Path messageRoot = Files.createTempDirectory("original-message-stores-");
        setTestSystemProperty("virtualhostnode.context.blueprint", new ObjectMapper().writeValueAsString(
                Map.of("type", "DERBY", "storePath", messageRoot.toString().replace(File.separatorChar, '/') +
                        "/${this:name}")));
        final Set<Path> existingDirectories = findWorkDirectories();
        Path workDirectory = null;
        boolean verified = false;
        try (final SpawnBrokerAdmin admin = new SpawnBrokerAdmin())
        {
            boolean invocationVerified = false;
            try
            {
                admin.beforeTestClass(getClass());
                admin.registerArtifactDirectory(messageRoot);
                final Set<Path> directories = findWorkDirectories();
                directories.removeAll(existingDirectories);
                assertEquals(1, directories.size());
                workDirectory = directories.iterator().next();
                final Method method = getClass().getMethod("completedOriginalStores", String.class);
                admin.beforeTestMethod(getClass(), method);
                final String name = admin.getVirtualHostName();
                final String nodeType = "org.apache.qpid.VirtualHostNode";
                final String hostType = "org.apache.qpid.VirtualHost";
                admin.createQueue("diagnosticQueue");
                admin.putMessageOnQueue("diagnosticQueue", "diagnostic");
                final Path configuration = Path.of((String) admin.getAttributes(true, name,
                        nodeType).get("storePath"));
                final Path messages = Path.of((String) admin.getAttributes(false, name, hostType).get("storePath"));
                if ("hostStopped".equals(mode))
                {
                    withBrokerManagement(admin, (facade, session) ->
                            facade.updateEntityUsingAmqpManagementAndReceiveResponse(name + "/" + name, hostType,
                                    Map.of("desiredState", "STOPPED"), session));
                }
                if ("stopped".equals(mode) || "changedAfterStop".equals(mode))
                {
                    admin.stop();
                    if ("changedAfterStop".equals(mode))
                    {
                        withBrokerManagement(admin, (facade, session) ->
                                facade.updateEntityUsingAmqpManagementAndReceiveResponse(name, nodeType,
                                        Map.of("context", "{\"changed\":true}"), session));
                    }
                }
                admin.afterTestMethod(getClass(), method);
                assertNull(admin.getVirtualHostName());
                assertEquals("STOPPED", admin.getAttributes(true, name, nodeType).get("state"));
                assertTrue(Files.readString(configuration.resolve(name + ".json")).contains("diagnosticQueue"));
                assertTrue(Files.exists(messages.resolve(name).resolve("service.properties")));
                if ("lateRetention".equals(mode))
                {
                    admin.preserveTestArtifacts();
                }
                invocationVerified = true;
            }
            finally
            {
                if (!invocationVerified)
                {
                    admin.preserveTestArtifacts();
                }
            }
        }
        assertEquals("lateRetention".equals(mode), Files.exists(workDirectory));
        assertEquals("lateRetention".equals(mode), Files.exists(messageRoot));
        // Delete only after the outer assertions pass, preserving the evidence of infrastructure regressions.
        if (Files.exists(workDirectory))
        {
            TestFileUtils.deleteRecursively(workDirectory);
            TestFileUtils.deleteRecursively(messageRoot);
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false,false", "false,true,false", "true,false,false", "true,true,false",
                "true,false,true", "true,true,true"})
    public void memoryRestartWithoutVirtualHost(final boolean separateStore, final boolean explicitStop,
                                               final boolean changeContext) throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "true");
        setTestSystemProperty("virtualhostnode.type", "Memory");
        final Path messageRoot = Files.createTempDirectory("memory-restart-message-stores-");
        setTestSystemProperty("virtualhostnode.context.blueprint", separateStore ?
                new ObjectMapper().writeValueAsString(Map.of("type", "DERBY", "storePath",
                        messageRoot.toString().replace(File.separatorChar, '/') + "/${this:name}")) :
                "{\"type\":\"ProvidedStore\"}");
        final Method method = getClass().getMethod("memoryRestartWithoutVirtualHost",
                boolean.class, boolean.class, boolean.class);
        try (final SpawnBrokerAdmin admin = new SpawnBrokerAdmin())
        {
            boolean verified = false;
            try
            {
                admin.beforeTestClass(getClass());
                admin.registerArtifactDirectory(messageRoot);
                admin.beforeTestMethod(getClass(), method);
                final String name = admin.getVirtualHostName();
                final String nodeType = "org.apache.qpid.VirtualHostNode";
                final String hostType = "org.apache.qpid.VirtualHost";
                final Path messages = separateStore ? Path.of((String) admin.getAttributes(true,
                        name + "/" + name, hostType).get("storePath")) : null;
                admin.createQueue("restartQueue");
                admin.putMessageOnQueue("restartQueue", "diagnostic");
                admin.stop();
                if (changeContext)
                {
                    withBrokerManagement(admin, (facade, session) ->
                            facade.updateEntityUsingAmqpManagementAndReceiveResponse(name, nodeType,
                                    Map.of("context", "{\"changed\":true}"), session));
                }
                admin.start();
                assertEquals("ACTIVE", admin.getAttributes(true, name, nodeType).get("state"));
                final BrokerAdminException missingHost = assertThrows(BrokerAdminException.class,
                        () -> admin.getAttributes(true, name + "/" + name, hostType));
                assertEquals(404, assertInstanceOf(AmqpManagementFacade.OperationUnsuccessfulException.class,
                        missingHost.getCause()).getStatusCode());
                if (explicitStop)
                {
                    admin.stop();
                }
                admin.afterTestMethod(getClass(), method);
                assertEquals("STOPPED", admin.getAttributes(true, name, nodeType).get("state"));
                if (separateStore)
                {
                    assertTrue(Files.exists(messages.resolve(name).resolve("service.properties")));
                }
                verified = true;
            }
            finally
            {
                if (!verified)
                {
                    admin.preserveTestArtifacts();
                }
            }
        }
        assertFalse(Files.exists(messageRoot));
    }

    @Test
    public void completedInvocationsReleaseConfigurationThreads() throws Exception
    {
        setTestSystemProperty("broker.clean.between.tests", "true");
        setTestSystemProperty("virtualhostnode.type", "JSON");
        setTestSystemProperty("virtualhostnode.context.blueprint", "{\"type\":\"Memory\"}");
        withBroker(admin ->
        {
            admin.beforeTestClass(getClass());
            final Method method = getClass().getMethod("completedInvocationsReleaseConfigurationThreads");
            final List<Path> configurations = new ArrayList<>();
            for (int i = 0; i < 3; i++)
            {
                admin.beforeTestMethod(getClass(), method);
                final String name = admin.getVirtualHostName();
                final Path store = Path.of((String) admin.getAttributes(true, name,
                        "org.apache.qpid.VirtualHostNode").get("storePath"));
                configurations.add(store.resolve(name + ".json"));
                admin.createQueue("diagnosticQueue");
                assertTrue(getVirtualHostNodeThreads(admin).contains("\"VirtualHostNode-" + name + "-Config\""));

                admin.afterTestMethod(getClass(), method);
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                String threads = getVirtualHostNodeThreads(admin);
                while (threads.contains("\"VirtualHostNode-") && System.nanoTime() < deadline)
                {
                    Thread.sleep(10);
                    threads = getVirtualHostNodeThreads(admin);
                }
                assertFalse(threads.contains("\"VirtualHostNode-"), threads);
            }
            for (final Path configuration : configurations)
            {
                assertTrue(Files.readString(configuration).contains("diagnosticQueue"),
                        "Stopped nodes must retain their original stores: " + configuration);
            }
        });
    }

    private String getVirtualHostNodeThreads(final SpawnBrokerAdmin admin) throws Exception
    {
        final AtomicReference<String> threads = new AtomicReference<>();
        withBrokerManagement(admin, (facade, session) ->
        {
            final byte[] output = (byte[]) facade.performOperationUsingAmqpManagement("", "findThreadStackTraces",
                    session, "org.apache.qpid.Broker",
                    Map.of("threadNameFindExpression", "^VirtualHostNode-.*-Config$"));
            threads.set(new String(output, UTF_8));
        });
        return threads.get();
    }

    private void withBrokerManagement(final SpawnBrokerAdmin admin, final ManagementAction action) throws Exception
    {
        final InetSocketAddress address = admin.getBrokerAddress(BrokerAdmin.PortType.AMQP);
        final Connection connection = getJmsProvider().getConnectionBuilder().setHost(address.getHostName())
                .setPort(address.getPort()).setVirtualHost("$management").setUsername(admin.getValidUsername())
                .setPassword(admin.getValidPassword()).build();
        try
        {
            connection.start();
            final Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
            try
            {
                action.run(getAmqpManagementFacade(), session);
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

    @FunctionalInterface
    private interface ManagementAction
    {
        void run(final AmqpManagementFacade facade, final Session session) throws JMSException;
    }

    private void withBroker(final BrokerAction action) throws Exception
    {
        try (final SpawnBrokerAdmin admin = new SpawnBrokerAdmin())
        {
            try
            {
                action.run(admin);
            }
            catch (Exception | Error e)
            {
                if (!(e instanceof TestAbortedException))
                {
                    admin.preserveTestArtifacts();
                }
                throw e;
            }
        }
    }

    @FunctionalInterface
    private interface BrokerAction
    {
        void run(SpawnBrokerAdmin admin) throws Exception;
    }

    private Set<Path> findWorkDirectories() throws Exception
    {
        try (final Stream<Path> paths = Files.list(Path.of(System.getProperty("java.io.tmpdir"))))
        {
            return paths.filter(path -> path.getFileName().toString().contains("-SpawnBrokerAdminTest-"))
                    .collect(Collectors.toSet());
        }
    }

    @Nested
    @RunBrokerAdmin(type = "SPAWN_BROKER_PER_CLASS")
    class Operations extends BrokerAdminUsingTestBase
    {
        @Test
        public void createQueue() throws Exception
        {
            final BrokerAdmin admin = getBrokerAdmin();
            final InetSocketAddress brokerAddress = admin.getBrokerAddress(BrokerAdmin.PortType.AMQP);
            admin.createQueue(getTestName());
            final Connection connection = getJmsProvider()
                    .getConnectionBuilder()
                    .setUsername(admin.getValidUsername())
                    .setPassword(admin.getValidPassword())
                    .setHost(brokerAddress.getHostName())
                    .setPort(brokerAddress.getPort())
                    .setVirtualHost(admin.getVirtualHostName())
                    .build();
            try
            {
                final Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                final Destination destination = session.createQueue(getTestName());
                final MessageProducer messageProducer = session.createProducer(destination);
                messageProducer.send(session.createTextMessage("Test"));

                final MessageConsumer consumer = session.createConsumer(destination);
                connection.start();

                final Message message = consumer.receive(getReceiveTimeout());
                assertThat(message, is(notNullValue()));
                assertThat(message, instanceOf(TextMessage.class));
                assertThat(((TextMessage) message).getText(), is(equalTo("Test")));
            }
            finally
            {
                connection.close();
            }
        }

        @Test
        public void deleteQueue() throws Exception
        {
            final BrokerAdmin admin = getBrokerAdmin();
            admin.createQueue(getTestName());
            admin.deleteQueue(getTestName());
            try
            {
                admin.getQueueDepthMessages(getTestName());
                fail("Get queue depth should fail as queue does not exists");
            }
            catch (BrokerAdminException e)
            {
                assertThat(e.getCause(), is(instanceOf(AmqpManagementFacade.OperationUnsuccessfulException.class)));
                assertThat(((AmqpManagementFacade.OperationUnsuccessfulException) e.getCause()).getStatusCode(),
                        is(equalTo(404)));
            }
        }

        @Test
        public void putMessageOnQueue() throws Exception
        {
            final BrokerAdmin admin = getBrokerAdmin();
            final InetSocketAddress brokerAddress = admin.getBrokerAddress(BrokerAdmin.PortType.AMQP);
            admin.createQueue(getTestName());
            admin.putMessageOnQueue(getTestName(), "Test");
            final Connection connection = getJmsProvider()
                    .getConnectionBuilder()
                    .setUsername(admin.getValidUsername())
                    .setPassword(admin.getValidPassword())
                    .setHost(brokerAddress.getHostName())
                    .setPort(brokerAddress.getPort())
                    .setVirtualHost(admin.getVirtualHostName())
                    .build();
            try
            {
                final Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                final Destination destination = session.createQueue(getTestName());
                final MessageConsumer consumer = session.createConsumer(destination);
                connection.start();

                final Message message = consumer.receive(getReceiveTimeout());
                assertThat(message, is(notNullValue()));
                assertThat(message, instanceOf(TextMessage.class));
                assertThat(((TextMessage) message).getText(), is(equalTo("Test")));
            }
            finally
            {
                connection.close();
            }
        }

        @Test
        public void getQueueDepthMessages() throws Exception
        {
            final BrokerAdmin admin = getBrokerAdmin();
            admin.createQueue(getTestName());
            admin.putMessageOnQueue(getTestName(), "Test");
            assertThat(admin.getQueueDepthMessages(getTestName()), is(equalTo(1)));
        }

        @Test
        public void restart() throws Exception
        {
            final BrokerAdmin admin = getBrokerAdmin();
            assumeTrue(admin.supportsRestart());
            final InetSocketAddress brokerAddress = admin.getBrokerAddress(BrokerAdmin.PortType.AMQP);
            admin.createQueue(getTestName());
            final Connection connection = getJmsProvider()
                    .getConnectionBuilder()
                    .setUsername(admin.getValidUsername())
                    .setPassword(admin.getValidPassword())
                    .setHost(brokerAddress.getHostName())
                    .setPort(brokerAddress.getPort())
                    .setVirtualHost(admin.getVirtualHostName())
                    .setSyncPublish(true)
                    .build();
            try
            {
                final Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                final Destination destination = session.createQueue(getTestName());
                final MessageProducer messageProducer = session.createProducer(destination);
                messageProducer.setDeliveryMode(DeliveryMode.NON_PERSISTENT);
                messageProducer.send(session.createTextMessage("Test"));
            }
            finally
            {
                connection.close();
            }

            assertThat(admin.getQueueDepthMessages(getTestName()), is(equalTo(1)));
            admin.restart();

            assertThat(admin.getQueueDepthMessages(getTestName()), is(equalTo(0)));
        }
    }
}
