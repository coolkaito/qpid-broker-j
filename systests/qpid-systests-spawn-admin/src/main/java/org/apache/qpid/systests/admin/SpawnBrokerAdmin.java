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
import static org.apache.qpid.systests.Utils.getAmqpManagementFacade;
import static org.apache.qpid.systests.Utils.getJmsProvider;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import javax.jms.Connection;
import javax.jms.JMSException;
import javax.jms.Session;
import javax.naming.NamingException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import org.apache.qpid.server.plugin.PluggableService;
import org.apache.qpid.server.util.SystemUtils;
import org.apache.qpid.systests.AmqpManagementFacade;
import org.apache.qpid.tests.utils.BrokerAdmin;
import org.apache.qpid.tests.utils.BrokerClassResources;
import org.apache.qpid.tests.utils.BrokerInvocationResources;
import org.apache.qpid.tests.utils.ConfigItem;
import org.apache.qpid.tests.utils.SystemTestBrokerContext;

@SuppressWarnings("unused")
@PluggableService
public class SpawnBrokerAdmin implements BrokerAdmin, Closeable
{
    private static final Logger LOGGER = LoggerFactory.getLogger(SpawnBrokerAdmin.class);

    public static final String SYSTEST_PROPERTY_SPAWN_BROKER_STARTUP_TIME = "qpid.systests.broker_startup_time";
    public static final String SYSTEST_PROPERTY_SPAWN_BROKER_SHUTDOWN_TIME = "qpid.systests.broker_shutdown_time";
    public static final String SYSTEST_PROPERTY_BROKER_OUTPUT_DRAIN_TIME = "qpid.systests.broker_output_drain_time";
    private static final String SYSTEST_PROPERTY_VIRTUALHOSTNODE_TYPE = "virtualhostnode.type";
    private static final String SYSTEST_PROPERTY_VIRTUALHOST_BLUEPRINT = "virtualhostnode.context.blueprint";
    private static final String SYSTEST_PROPERTY_INITIAL_CONFIGURATION_LOCATION = "qpid.initialConfigurationLocation";
    static final String SYSTEST_PROPERTY_BUILD_CLASSPATH_FILE = "qpid.systests.build.classpath.file";
    private static final String AMQP_QUEUE_TYPE = "org.apache.qpid.Queue";
    private static final String AMQP_NODE_TYPE = "org.apache.qpid.VirtualHostNode";
    private static final String AMQP_VIRTUAL_HOST_TYPE = "org.apache.qpid.VirtualHost";
    private static final AtomicLong COUNTER = new AtomicLong();

    private final long _id = COUNTER.incrementAndGet();
    private BrokerClassResources _classResources;
    private BrokerInvocationResources _invocationResources;

    private String _currentWorkDirectory;
    private ExecutorService _executorService;
    private Future<?> _outputHandler;
    private Process _process;
    private Integer _pid;
    private List<ListeningPort> _ports;
    private boolean _isPersistentStore;
    private String _virtualHostNodeName;

    @Override
    public void beforeTestClass(final Class testClass)
    {
        if (_classResources == null)
        {
            final BrokerClassResources resources = new BrokerClassResources(testClass, null);
            resources.attach(this);
        }
        startBroker(testClass);
    }

    @Override
    public void beforeTestMethod(final Class testClass, final Method method)
    {
        _invocationResources = _classResources.invocation(method, null);
        _invocationResources.start();
    }

    @Override
    public void beforeTestMethod(final Class testClass, final Method method, final String virtualHostNodeName)
    {
        final String nodeType = System.getProperty(SYSTEST_PROPERTY_VIRTUALHOSTNODE_TYPE, "JSON");
        final Map<String, Object> attributes = getNodeAttributes(virtualHostNodeName, nodeType);

        createVirtualHostNode(virtualHostNodeName, nodeType, attributes);
    }

    @Override
    public void afterTestMethod(final Class testClass, final Method method)
    {
        if (_invocationResources != null)
        {
            _invocationResources.close();
        }
    }

    @Override
    public void finishInvocationRuntime(final Class testClass, final Method method)
    {
        try
        {
            if (_virtualHostNodeName != null)
            {
                transitionVirtualHostNode(Map.of("defaultVirtualHostNode", false, "desiredState", "STOPPED"));
            }
        }
        finally
        {
            _virtualHostNodeName = null;
        }
    }

    @Override
    public void setClassResources(final BrokerClassResources resources)
    {
        _classResources = resources;
    }

    @Override
    public void setInvocationResources(final BrokerInvocationResources resources)
    {
        _invocationResources = resources;
    }

    @Override
    public void registerArtifactDirectory(final Path directory)
    {
        _classResources.registerDirectory(directory);
    }

    @Override
    public void preserveTestArtifacts()
    {
        if (_classResources != null)
        {
            _classResources.retain();
        }
    }

    @Override
    public void afterTestClass(final Class testClass)
    {
        close();
    }

    @Override
    public void finishClassRuntime(final Class testClass)
    {
        shutdownBroker();
    }

    @Override
    public InetSocketAddress getBrokerAddress(final PortType portType)
    {
        if (_ports == null)
        {
            throw new IllegalArgumentException("Port information not present");
        }
        Integer port = null;
        switch (portType)
        {
            case AMQP:
                for (ListeningPort p : _ports)
                {
                    if (p.getTransport().contains("TCP"))
                    {
                        port = p.getPort();
                        break;
                    }
                }
                break;
            default:
                throw new IllegalArgumentException(String.format("Unknown port type '%s'", portType));
        }
        if (port == null)
        {
            throw new IllegalArgumentException(String.format("Cannot find port of type '%s'", portType));
        }
        return new InetSocketAddress(port);
    }

    @Override
    public void createQueue(final String queueName)
    {
        invokeManagementOperation(false, (amqpManagementFacade, session) -> {
            amqpManagementFacade.createEntityAndAssertResponse(queueName,
                                                               AMQP_QUEUE_TYPE,
                                                               Collections.emptyMap(),
                                                               session);
            return null;
        });
        invokeManagementOperation(false, (amqpManagementFacade, session) -> {
            // bind queue to direct exchange automatically
            Map<String, Object> arguments = new HashMap<>();
            arguments.put("destination", queueName);
            arguments.put("bindingKey", queueName);
            amqpManagementFacade.performOperationUsingAmqpManagement("amq.direct",
                                                                     "bind",
                                                                     session,
                                                                     "org.apache.qpid.DirectExchange",
                                                                     arguments);
            return null;
        });
    }

    @Override
    public void deleteQueue(final String queueName)
    {
        invokeManagementOperation(false, (amqpManagementFacade, session) -> {
            amqpManagementFacade.deleteEntityUsingAmqpManagement(queueName,
                                                                 session,
                                                                 AMQP_QUEUE_TYPE);
            return null;
        });
    }

    @Override
    public void putMessageOnQueue(final String queueName, final String... messages)
    {
        for (String content : messages)
        {
            final Map<String, Object> message = new HashMap<>();
            message.put("content", content);
            message.put("address", queueName);
            message.put("mimeType", "text/plain");

            invokeManagementOperation(false, (amqpManagementFacade, session) -> {
                amqpManagementFacade.performOperationUsingAmqpManagement(_virtualHostNodeName,
                                                                         "publishMessage",
                                                                         session,
                                                                         AMQP_VIRTUAL_HOST_TYPE,
                                                                         Collections.singletonMap("message",
                                                                                                  message));
                return null;
            });
        }
    }

    @Override
    public int getQueueDepthMessages(final String testQueueName)
    {
        return invokeManagementOperation(false, (amqpManagementFacade, session) -> {
            Map<String, Object> arguments = Collections.singletonMap("statistics",
                                                                     Collections.singletonList("queueDepthMessages"));
            Object statistics = amqpManagementFacade.performOperationUsingAmqpManagement(testQueueName,
                                                                                         "getStatistics",
                                                                                         session,
                                                                                         AMQP_QUEUE_TYPE,
                                                                                         arguments);

            @SuppressWarnings("unchecked")
            Map<String, Object> stats = (Map<String, Object>) statistics;
            return ((Number) stats.get("queueDepthMessages")).intValue();
        });
    }

    @Override
    public boolean supportsRestart()
    {
        return _isPersistentStore;
    }

    @Override
    public CompletableFuture<Void> restart()
    {
        stop();
        start();
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public boolean isAnonymousSupported()
    {
        return true;
    }

    @Override
    public boolean isSASLSupported()
    {
        return true;
    }

    @Override
    public boolean isSASLMechanismSupported(final String mechanismName)
    {
        return true;
    }

    @Override
    public boolean isWebSocketSupported()
    {
        return false;
    }

    @Override
    public boolean isQueueDepthSupported()
    {
        return true;
    }

    @Override
    public boolean isManagementSupported()
    {
        return true;
    }

    @Override
    public boolean isPutMessageOnQueueSupported()
    {
        return true;
    }

    @Override
    public boolean isDeleteQueueSupported()
    {
        return true;
    }

    @Override
    public String getValidUsername()
    {
        return "admin";
    }

    @Override
    public String getValidPassword()
    {
        return "admin";
    }

    @Override
    public String getKind()
    {
        return KIND_BROKER_J;
    }

    @Override
    public String getType()
    {
        return "SPAWN_BROKER_PER_CLASS";
    }

    @Override
    public void close()
    {
        if (_classResources != null)
        {
            _classResources.close();
        }
        else
        {
            shutdownBroker();
        }
    }

    /** Creates a custom node from the setup callback of an already registered invocation. */
    protected void createVirtualHostNode(final String virtualHostNodeName,
                                        final String nodeType,
                                        final Map<String, Object> attributes)
    {
        _isPersistentStore = !"Memory".equals(nodeType);
        _virtualHostNodeName = virtualHostNodeName;

        if (!attributes.containsKey("qpid-type"))
        {
            attributes.put("qpid-type", nodeType);
        }

        invokeManagementOperation(true, ((amqpManagementFacade, session) -> {
            amqpManagementFacade.createEntityAndAssertResponse(virtualHostNodeName,
                                                               AMQP_NODE_TYPE,
                                                               attributes,
                                                               session);
            return null;
        }));
    }

    public void start()
    {
        if (_virtualHostNodeName == null)
        {
            throw new BrokerAdminException("Virtual host is not created");
        }
        transitionVirtualHostNode(Map.of("desiredState", "ACTIVE"));
    }

    public void stop()
    {
        if (_virtualHostNodeName == null)
        {
            throw new BrokerAdminException("Virtual host is not created");
        }
        transitionVirtualHostNode(Map.of("desiredState", "STOPPED"));
    }

    private void transitionVirtualHostNode(final Map<String, Object> attributes)
    {
        invokeManagementOperation(true, (amqpManagementFacade, session) ->
        {
            amqpManagementFacade.updateEntityUsingAmqpManagementAndReceiveResponse(_virtualHostNodeName,
                    AMQP_NODE_TYPE, attributes, session);
            return null;
        });
    }

    public Object awaitAttributeValue(long timeLimitMilliseconds,
                                      boolean isBrokerManagement,
                                      String name,
                                      String type,
                                      String attributeName,
                                      Object... attributeValue)
    {
        Object value;
        long limit = System.currentTimeMillis() + timeLimitMilliseconds;

        do
        {
            value = invokeManagementOperation(isBrokerManagement, ((amqpManagementFacade, session) -> {

                Map<String, Object> object = null;
                try
                {
                    object = amqpManagementFacade.readEntityUsingAmqpManagement(session, type, name, false);
                }
                catch (AmqpManagementFacade.OperationUnsuccessfulException e)
                {
                    if (e.getStatusCode() != 404)
                    {
                        throw e;
                    }
                }
                return object == null ? null : object.get(attributeName);
            }));

            final Object lookup = value;
            if (Arrays.stream(attributeValue).anyMatch(v -> v.equals(lookup)))
            {
                break;
            }
            else
            {
                try
                {
                    Thread.sleep(50);
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
        while (System.currentTimeMillis() < limit);
        return value;
    }

    @Override
    public String getVirtualHostName()
    {
        return _virtualHostNodeName;
    }

    public void update(final boolean brokerManagement,
                       final String name,
                       final String type,
                       final Map<String, Object> attributes)
    {
        invokeManagementOperation(brokerManagement, (amqpManagementFacade, session) -> {
            amqpManagementFacade.updateEntityUsingAmqpManagement(name,
                                                                 session,
                                                                 type,
                                                                 attributes);
            return null;
        });
    }

    public Map<String, Object> getAttributes(final boolean brokerManagement, final String name, final String type)
    {
        return invokeManagementOperation(brokerManagement,
                                         (amqpManagementFacade, session) -> amqpManagementFacade.readEntityUsingAmqpManagement(
                                                 session,
                                                 type,
                                                 name,
                                                 false));
    }

    public String dumpThreads()
    {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try
        {
            Process process = Runtime.getRuntime().exec("jstack " + _pid);
            InputStream is = process.getInputStream();
            byte[] buffer = new byte[1024];
            int length;
            while ((length = is.read(buffer)) != -1)
            {
                baos.write(buffer, 0, length);
            }
            return new String(baos.toByteArray());
        }
        catch (Exception e)
        {
            LOGGER.error("Error whilst collecting thread dump for " + _pid, e);
            return "";
        }
        finally
        {
            try
            {
                baos.close();
            }
            catch (IOException e)
            {
                // ignore
            }
        }
    }

    private Map<String, Object> getNodeAttributes(final String virtualHostNodeName, final String nodeType)
    {
        String storeDir;
        if (System.getProperty("profile", "").startsWith("java-dby-mem"))
        {
            storeDir = ":memory:";
        }
        else
        {
            storeDir = "${qpid.work_dir}" + File.separator + virtualHostNodeName;
        }
        Map<String, Object> attributes = new HashMap<>();
        String blueprint =
                System.getProperty(SYSTEST_PROPERTY_VIRTUALHOST_BLUEPRINT, "{\"type\":\"ProvidedStore\"}");
        LOGGER.debug("Creating Virtual host {} from blueprint: {}", virtualHostNodeName, blueprint);

        attributes.put("name", virtualHostNodeName);
        attributes.put("type", nodeType);
        attributes.put("qpid-type", nodeType);
        String contextAsString;
        try
        {
            contextAsString =
                    new ObjectMapper().writeValueAsString(Collections.singletonMap("virtualhostBlueprint",
                                                                                   blueprint));
        }
        catch (JacksonException e)
        {
            throw new BrokerAdminException("Cannot create virtual host as context serialization failed", e);
        }
        attributes.put("context", contextAsString);
        attributes.put("defaultVirtualHostNode", true);
        attributes.put("virtualHostInitialConfiguration", blueprint);
        attributes.put("storePath", storeDir);
        return attributes;
    }

    private <T> T invokeManagementOperation(boolean isBrokerOperation, AmqpManagementOperation<T> operation)
    {
        try
        {
            InetSocketAddress brokerAddress = getBrokerAddress(BrokerAdmin.PortType.AMQP);

            final Connection connection = getJmsProvider().getConnectionBuilder()
                                                          .setVirtualHost(isBrokerOperation
                                                                                  ? "$management"
                                                                                  : getVirtualHostName())
                                                          .setClientId("admin-" + UUID.randomUUID().toString())
                                                          .setHost(brokerAddress.getHostName())
                                                          .setPort(brokerAddress.getPort())
                                                          .setFailover(false)
                                                          .build();
            try
            {
                connection.start();
                final Session session = connection.createSession(false, Session.AUTO_ACKNOWLEDGE);
                try
                {
                    return operation.invoke(getAmqpManagementFacade(), session);
                }
                catch (AmqpManagementFacade.OperationUnsuccessfulException | JMSException e)
                {
                    throw new BrokerAdminException("Cannot perform operation", e);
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
        catch (JMSException | NamingException e)
        {
            throw new BrokerAdminException("Cannot create connection to broker", e);
        }
    }

    private void startBroker(final Class testClass)
    {
        try
        {
            _currentWorkDirectory = _classResources.createDirectory(
                    "qpid-work-" + testClass.getSimpleName()).toString();

            String readyLogPattern = "BRK-1004 : Qpid Broker Ready";

            LOGGER.debug("Spawning broker working folder: {}", _currentWorkDirectory);
            int startUpTime = Integer.getInteger(SYSTEST_PROPERTY_SPAWN_BROKER_STARTUP_TIME, 30000);

            LOGGER.debug("Spawning broker permitted start-up time: {}", startUpTime);

            ProcessBuilder processBuilder = createBrokerProcessBuilder(_currentWorkDirectory, testClass);
            processBuilder.redirectErrorStream(true);

            Map<String, String> processEnvironment = processBuilder.environment();
            processEnvironment.put("QPID_PNAME", String.format("-DPNAME=QPBRKR -DTNAME=\"%s\"", testClass.getName()));

            CountDownLatch readyLatch = new CountDownLatch(1);
            long startTime = System.currentTimeMillis();

            LOGGER.debug("Starting broker process");
            _process = processBuilder.start();

            BrokerSystemOutputHandler brokerSystemOutputHandler =
                    new BrokerSystemOutputHandler(_process.getInputStream(),
                                                  readyLatch
                    );

            _executorService = Executors.newFixedThreadPool(1, r -> {
                Thread t = new Thread(r, "SPAWN-" + _id);
                t.setDaemon(true);
                return t;
            });

            _outputHandler = _executorService.submit(brokerSystemOutputHandler);
            if (!readyLatch.await(startUpTime, TimeUnit.MILLISECONDS))
            {
                LOGGER.warn("Spawned broker failed to become ready within {} ms. Ready line '{}'",
                            startUpTime, readyLogPattern);
                throw new BrokerAdminException(String.format(
                        "Broker failed to become ready within %d ms. Stop line : %s",
                        startUpTime,
                        readyLogPattern));
            }

            _pid = brokerSystemOutputHandler.getPID();
            _ports = brokerSystemOutputHandler.getAmqpPorts();

            if (_pid == -1)
            {
                throw new BrokerAdminException("Broker PID is not detected");
            }

            if (_ports.size() == 0)
            {
                throw new BrokerAdminException("Broker port is not detected");
            }

            try
            {
                int exit = _process.exitValue();
                LOGGER.info("broker aborted: {}", exit);
                throw new BrokerAdminException("broker aborted: " + exit);
            }
            catch (IllegalThreadStateException e)
            {
                // ignore
            }

            LOGGER.info("Broker was started successfully within {} milliseconds, broker PID {}",
                        System.currentTimeMillis() - startTime,
                        _pid);
            LOGGER.info("Broker ports: {}", _ports);
        }
        catch (RuntimeException | Error e)
        {
            cleanupFailedStartup(e);
            throw e;
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            cleanupFailedStartup(e);
            throw new BrokerAdminException("Interrupted whilst starting broker", e);
        }
        catch (Exception e)
        {
            cleanupFailedStartup(e);
            throw new BrokerAdminException(String.format("Unexpected exception on broker startup: %s", e), e);
        }
    }

    private void cleanupFailedStartup(final Throwable startupFailure)
    {
        LOGGER.warn("Broker failed to start");
        preserveTestArtifacts();
        try
        {
            shutdownBroker();
        }
        catch (RuntimeException | Error cleanupFailure)
        {
            if (startupFailure != cleanupFailure)
            {
                startupFailure.addSuppressed(cleanupFailure);
            }
        }
    }


    ProcessBuilder createBrokerProcessBuilder(final String currentWorkDirectory, final Class testClass)
            throws IOException
    {
        String initialConfiguration = System.getProperty(SYSTEST_PROPERTY_INITIAL_CONFIGURATION_LOCATION);
        if (initialConfiguration == null)
        {
            throw new BrokerAdminException(
                    String.format("No initial configuration is found: JVM property '%s' is not set.",
                                  SYSTEST_PROPERTY_INITIAL_CONFIGURATION_LOCATION));
        }

        File testInitialConfiguration = new File(currentWorkDirectory, "initial-configuration.json");
        if (!testInitialConfiguration.createNewFile())
        {
            throw new BrokerAdminException("Failed to create a file for a copy of initial configuration");
        }
        if (initialConfiguration.startsWith("classpath:"))
        {
            String config = initialConfiguration.substring("classpath:".length());
            try (InputStream is = getClass().getClassLoader().getResourceAsStream(config);
                 OutputStream os = new FileOutputStream(testInitialConfiguration))
            {
                is.transferTo(os);
            }
        }
        else
        {
            Files.copy(new File(initialConfiguration).toPath(), testInitialConfiguration.toPath());
        }

        String classpath;
        File file = new File(System.getProperty(SYSTEST_PROPERTY_BUILD_CLASSPATH_FILE));
        if (!file.exists())
        {
            throw new BrokerAdminException(String.format("Cannot find file with classpath: %s",
                                                         file.getAbsoluteFile()));
        }
        else
        {
            classpath = new String(Files.readAllBytes(file.toPath()), UTF_8);
        }

        final ConfigItem[] configItems = (ConfigItem[]) testClass.getAnnotationsByType(ConfigItem.class);

        List<String> jvmArguments = new ArrayList<>();
        jvmArguments.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        jvmArguments.add("-Djava.io.tmpdir=" + escape(System.getProperty("java.io.tmpdir")));
        jvmArguments.add("-Dlogback.configurationFile=default-broker-logback.xml");
        jvmArguments.add("-Dqpid.tests.mms.messagestore.persistence=true");
        jvmArguments.addAll(Arrays.stream(configItems)
                                  .filter(ConfigItem::jvm)
                                  .map(ci -> String.format("-D%s=%s", ci.name(), ci.value()))
                                  .collect(Collectors.toList()));
        jvmArguments.add("org.apache.qpid.server.Main");
        jvmArguments.add("--store-type");
        jvmArguments.add("JSON");
        jvmArguments.add("--initial-config-path");
        jvmArguments.add(escape(testInitialConfiguration.toString()));

        Map<String, String> context = new HashMap<>();
        context.put("qpid.work_dir", escape(currentWorkDirectory));
        context.put("qpid.port.protocol_handshake_timeout", "1000000");
        context.put("qpid.amqp_port", "0");

        SystemTestBrokerContext.applyResourceDefaults(context);
        SystemTestBrokerContext.copyBrokerSystemProperties(context);

        context.putAll(Arrays.stream(configItems)
                             .filter(i -> !i.jvm())
                             .collect(Collectors.toMap(ConfigItem::name,
                                                       ConfigItem::value,
                                                       (name, value) -> value)));

        context.forEach((key, value) -> jvmArguments.addAll(Arrays.asList("-prop",
                                                                          String.format("%s=%s", key, value))));

        LOGGER.debug("Spawning broker JVM :", jvmArguments);
        String[] cmd = jvmArguments.toArray(new String[jvmArguments.size()]);

        LOGGER.debug("command line:" + String.join(" ", jvmArguments));
        ProcessBuilder ps = new ProcessBuilder(cmd);
        ps.environment().put("CLASSPATH", classpath);
        return ps;
    }

    private String escape(String value)
    {
        if (SystemUtils.isWindows() && value.contains("\"") && !value.startsWith("\""))
        {
            return "\"" + value.replaceAll("\"", "\"\"") + "\"";
        }
        else
        {
            return value;
        }
    }

    private void shutdownBroker()
    {
        final AtomicBoolean interrupted = new AtomicBoolean(Thread.interrupted());
        try
        {
            shutdownBroker(interrupted);
        }
        finally
        {
            if (interrupted.get())
            {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void shutdownBroker(final AtomicBoolean interrupted)
    {
        final Process process = _process;
        boolean terminated = process == null;
        try
        {
            final long shutdownTime = Math.max(1L,
                    Long.getLong(SYSTEST_PROPERTY_SPAWN_BROKER_SHUTDOWN_TIME, 10000L));
            final long gracefulDeadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(shutdownTime);
            if (SystemUtils.isWindows() && process != null)
            {
                doWindowsKill(gracefulDeadline, interrupted);
            }

            if (process != null)
            {
                LOGGER.info("Destroying broker process");
                // Process.destroy() closes stdout before the output handler can drain shutdown diagnostics.
                final ProcessHandle processHandle = process.toHandle();
                processHandle.destroy();
                terminated = !interrupted.get() && awaitProcess(process, gracefulDeadline, interrupted);
                final boolean forcedTermination = !terminated;
                if (forcedTermination)
                {
                    preserveTestArtifacts();
                    LOGGER.warn("Forcing broker process termination");
                    processHandle.destroyForcibly();
                    terminated = awaitProcess(process,
                            System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(shutdownTime), interrupted);
                }
                if (!terminated)
                {
                    preserveTestArtifacts();
                    throw new BrokerAdminException("Broker did not terminate within the shutdown time limit");
                }
                LOGGER.info("Broker exited: {}", process.exitValue());

                BrokerAdminException shutdownFailure = forcedTermination ?
                        new BrokerAdminException("Broker shutdown required forced termination") : null;
                try
                {
                    awaitOutputHandler(interrupted);
                    closeProcessStreams(process);
                }
                catch (BrokerAdminException e)
                {
                    preserveTestArtifacts();
                    if (shutdownFailure == null)
                    {
                        shutdownFailure = e;
                    }
                    else
                    {
                        shutdownFailure.addSuppressed(e);
                    }
                    // Closing a pipe can block behind its reader. Keep that cleanup off the test thread.
                    final Thread closer = new Thread(() -> closeProcessStreams(process), "SPAWN-" + _id + "-cleanup");
                    closer.setDaemon(true);
                    closer.start();
                }
                if (shutdownFailure != null)
                {
                    throw shutdownFailure;
                }
            }
        }
        catch (RuntimeException | Error e)
        {
            preserveTestArtifacts();
            throw e;
        }
        finally
        {
            if (_executorService != null)
            {
                if (_outputHandler != null && !_outputHandler.isDone())
                {
                    _outputHandler.cancel(true);
                }
                _executorService.shutdown();
                _executorService = null;
            }
            _outputHandler = null;
            if (_ports != null)
            {
                _ports.clear();
                _ports = null;
            }
            if (terminated)
            {
                _pid = null;
                _process = null;
            }

        }
    }

    private void doWindowsKill(final long deadline, final AtomicBoolean interrupted)
    {
        if (_pid != null)
        {
            try
            {
                final Process process = new ProcessBuilder("taskkill", "/PID", Integer.toString(_pid), "/T", "/F")
                        .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                        .redirectError(ProcessBuilder.Redirect.DISCARD).start();
                if (!awaitProcess(process, deadline, interrupted))
                {
                    process.destroyForcibly();
                    LOGGER.warn("Timed out waiting for taskkill for broker PID {}", _pid);
                }
            }
            catch (IOException e)
            {
                LOGGER.error("Error whilst killing process " + _pid, e);
            }
        }
    }

    private static boolean awaitProcess(final Process process, final long deadline, final AtomicBoolean interrupted)
    {
        do
        {
            try
            {
                return process.waitFor(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            }
            catch (InterruptedException e)
            {
                interrupted.set(true);
            }
        }
        while (System.nanoTime() < deadline);
        return false;
    }

    private void awaitOutputHandler(final AtomicBoolean interrupted)
    {
        if (_outputHandler == null)
        {
            return;
        }
        final long drainTime = Math.max(1L, Long.getLong(SYSTEST_PROPERTY_BROKER_OUTPUT_DRAIN_TIME, 5000L));
        final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(drainTime);
        InterruptedException interruption = null;
        do
        {
            try
            {
                _outputHandler.get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                return;
            }
            catch (InterruptedException e)
            {
                interrupted.set(true);
                interruption = e;
            }
            catch (ExecutionException | TimeoutException e)
            {
                LOGGER.warn("Could not finish reading broker output", e);
                throw new BrokerAdminException("Could not finish reading broker output", e);
            }
        }
        while (System.nanoTime() < deadline);
        LOGGER.warn("Interrupted while draining broker output; the drain time limit expired");
        throw new BrokerAdminException("Interrupted while draining broker output; the drain time limit expired",
                interruption);
    }

    private static void closeProcessStreams(final Process process)
    {
        for (final Closeable stream : List.of(process.getInputStream(), process.getErrorStream(),
                process.getOutputStream()))
        {
            try
            {
                stream.close();
            }
            catch (IOException ignore)
            {
                // The process has exited; there is no further recovery for a closed pipe.
            }
        }
    }

    private static final class BrokerSystemOutputHandler implements Runnable
    {
        private final Logger LOGGER = LoggerFactory.getLogger(BrokerSystemOutputHandler.class);

        private final BufferedReader _in;
        private final List<ListeningPort> _amqpPorts;
        private final Pattern _readyPattern;
        private final Pattern _pidPattern;
        private final Pattern _amqpPortPattern;
        private final CountDownLatch _readyLatch;

        private volatile boolean _seenReady;
        private volatile int _pid;

        private BrokerSystemOutputHandler(InputStream in, CountDownLatch readyLatch)
        {
            _amqpPorts = new ArrayList<>();
            _seenReady = false;
            _in = new BufferedReader(new InputStreamReader(in));

            _readyPattern = Pattern.compile("BRK-1004 : Qpid Broker Ready");
            _amqpPortPattern = Pattern.compile("BRK-1002 : Starting : Listening on (\\w*) port ([0-9]+)");
            _pidPattern = Pattern.compile("BRK-1017 : Process : PID : ([0-9]+)");
            _readyLatch = readyLatch;
        }

        @Override
        public void run()
        {
            try (final BufferedReader reader = _in)
            {
                String line;
                while ((line = reader.readLine()) != null)
                {
                    LOGGER.info(line);

                    if (!_seenReady)
                    {
                        checkPortListeningLog(line, _amqpPortPattern, _amqpPorts);

                        Matcher pidMatcher = _pidPattern.matcher(line);
                        if (pidMatcher.find())
                        {
                            if (pidMatcher.groupCount() > 0)
                            {
                                _pid = Integer.parseInt(pidMatcher.group(1));
                            }
                        }

                        Matcher readyMatcher = _readyPattern.matcher(line);
                        if (readyMatcher.find())
                        {
                            _seenReady = true;
                            _readyLatch.countDown();
                        }
                    }
                }
            }
            catch (IOException e)
            {
                throw new BrokerAdminException("Could not read broker output; final diagnostic lines may be lost", e);
            }
        }

        private void checkPortListeningLog(final String line,
                                           final Pattern portPattern,
                                           final List<ListeningPort> ports)
        {
            Matcher portMatcher = portPattern.matcher(line);
            if (portMatcher.find())
            {
                ports.add(new ListeningPort(portMatcher.group(1),
                                            Integer.parseInt(portMatcher.group(2))));
            }
        }

        int getPID()
        {
            return _pid;
        }

        List<ListeningPort> getAmqpPorts()
        {
            return _amqpPorts;
        }
    }

    private static class ListeningPort
    {
        private final String _transport;
        private final int _port;

        ListeningPort(final String transport, final int port)
        {
            _transport = transport;
            _port = port;
        }

        String getTransport()
        {
            return _transport;
        }

        int getPort()
        {
            return _port;
        }

        @Override
        public String toString()
        {
            return "ListeningPort{" +
                   ", _transport='" + _transport + '\'' +
                   ", _port=" + _port +
                   '}';
        }
    }

    private interface AmqpManagementOperation<T>
    {
        T invoke(AmqpManagementFacade amqpManagementFacade, Session session) throws JMSException;

        default <V> AmqpManagementOperation<V> andThen(AmqpManagementOperation<V> after)
        {
            Objects.requireNonNull(after);

            return (amqpManagementFacade, session) -> {
                invoke(amqpManagementFacade, session);
                return after.invoke(amqpManagementFacade, session);
            };
        }
    }
}
