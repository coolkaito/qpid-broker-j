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
 *
 */

package org.apache.qpid.tests.utils;

import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.concurrent.CompletableFuture;

import org.apache.qpid.server.plugin.Pluggable;

public interface BrokerAdmin extends Pluggable
{
    String KIND_BROKER_J = "broker-j";
    String TEST_QUEUE_NAME = "testQueue";
    Long RESTART_TIMEOUT = Long.getLong("brokerAdmin.restart_timeout", 10000);

    void beforeTestClass(final Class testClass);
    void beforeTestMethod(final Class testClass, final Method method);
    void afterTestMethod(final Class testClass, final Method method);
    void afterTestClass(final Class testClass);

    default void setClassResources(final BrokerClassResources resources)
    {
    }

    default void setInvocationResources(final BrokerInvocationResources resources)
    {
    }

    default void beforeTestMethod(final Class testClass, final Method method, final String invocationName)
    {
        beforeTestMethod(testClass, method);
    }

    /** Finishes runtime resources only. The class owner restores settings and deletes files afterwards. */
    default void finishClassRuntime(final Class testClass)
    {
        afterTestClass(testClass);
    }

    default void finishInvocationRuntime(final Class testClass, final Method method)
    {
        afterTestMethod(testClass, method);
    }

    /** Registers an exclusively owned external fixture directory at allocation time. */
    default void registerArtifactDirectory(final Path directory)
    {
        throw new UnsupportedOperationException("Artifact ownership is not supported");
    }

    /**
     * Preserves the current test's stores and working directory for failure diagnostics.
     */
    default void preserveTestArtifacts()
    {
    }

    /**
     * Returns the current per-test virtual host name, or null when the admin does not create per-test hosts.
     */
    default String getVirtualHostName()
    {
        return null;
    }

    InetSocketAddress getBrokerAddress(PortType portType);

    void createQueue(String queueName);
    void deleteQueue(String queueName);
    void putMessageOnQueue(String queueName, String... messages);
    int getQueueDepthMessages(String testQueueName);

    boolean supportsRestart();
    CompletableFuture<Void> restart();

    boolean isAnonymousSupported();
    boolean isSASLSupported();
    boolean isSASLMechanismSupported(String mechanismName);
    boolean isWebSocketSupported();
    boolean isQueueDepthSupported();
    boolean isManagementSupported();
    boolean isPutMessageOnQueueSupported();
    boolean isDeleteQueueSupported();

    /**
     * Indicates whether a persistent message store and flow-to-disk statistics are available.
     */
    default boolean isFlowToDiskSupported()
    {
        return false;
    }

    /**
     * Returns the virtual host's cumulative number of bytes evacuated from memory by flow-to-disk.
     */
    default long getBytesEvacuatedFromMemory()
    {
        throw new UnsupportedOperationException("Flow-to-disk statistics are not supported");
    }

    /**
     * Indicates whether connection lookup and asynchronous close operations are available.
     */
    default boolean isConnectionManagementSupported()
    {
        return false;
    }

    /**
     * Reports whether the current virtual host has a registered connection with the given AMQP client ID.
     */
    default boolean isConnectionRegistered(final String clientId)
    {
        throw new UnsupportedOperationException("Connection management is not supported");
    }

    /**
     * Requests a management close of the connection with the given AMQP client ID.
     *
     * @return a future completed after the connection transport and model object have closed
     */
    default CompletableFuture<Void> closeConnectionAsync(final String clientId)
    {
        throw new UnsupportedOperationException("Connection management is not supported");
    }

    String getValidUsername();
    String getValidPassword();

    String getKind();

    default PortType getPreferredPortType()
    {
        return isAnonymousSupported() ? PortType.ANONYMOUS_AMQP : PortType.AMQP;
    }

    enum PortType
    {
        ANONYMOUS_AMQP,
        ANONYMOUS_AMQPWS,
        AMQP,
        HTTP
    }
}
