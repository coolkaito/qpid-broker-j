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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.testkit.engine.EngineExecutionResults;
import org.junit.platform.testkit.engine.EngineTestKit;

import org.apache.qpid.test.utils.TestFileUtils;
import org.apache.qpid.test.utils.UnitTestBase;

class RetainedVirtualHostTest extends UnitTestBase
{
    private static final List<String> VIRTUAL_HOST_NAMES = new ArrayList<>();
    private static Set<Path> _existingDirectories;
    private static Path _workDirectory;

    @Test
    void testFailedInvocationDoesNotPreventLaterInvocations() throws Exception
    {
        final Thread.UncaughtExceptionHandler handler = Thread.getDefaultUncaughtExceptionHandler();
        final Set<Path> existingDirectories = findWorkDirectories();
        _existingDirectories = existingDirectories;
        _workDirectory = null;
        boolean verified = false;
        VIRTUAL_HOST_NAMES.clear();
        try
        {
            final EngineExecutionResults results = EngineTestKit.engine("junit-jupiter")
                    .selectors(selectClass(RetainedInvocationCase.class)).execute();
            results.containerEvents().failed().stream().forEach(event ->
            {
                final Throwable failure = event.getPayload(TestExecutionResult.class).orElseThrow()
                        .getThrowable().orElseThrow();
                throw new AssertionError("Could not run retained-invocation fixture", failure);
            });
            results.testEvents().assertStatistics(statistics -> statistics.started(3).succeeded(2).failed(1));

            assertEquals(3, new HashSet<>(VIRTUAL_HOST_NAMES).size());
            final Set<Path> retainedDirectories = findWorkDirectories();
            retainedDirectories.removeAll(existingDirectories);
            assertEquals(1, retainedDirectories.size(), "The failed invocation's broker directory must be retained");
            final Path workDirectory = retainedDirectories.iterator().next();
            final String failedVirtualHost = VIRTUAL_HOST_NAMES.get(0);
            final Path configuration = workDirectory.resolve(failedVirtualHost).resolve(failedVirtualHost + ".json");
            assertTrue(Files.readString(configuration).contains("invocationQueue"),
                    "The failed invocation's persisted queue configuration must be retained");
            for (final String virtualHostName : VIRTUAL_HOST_NAMES.subList(1, VIRTUAL_HOST_NAMES.size()))
            {
                assertTrue(Files.exists(workDirectory.resolve(virtualHostName).resolve(virtualHostName + ".json")),
                        "A failed class must retain the original stores from all invocations");
            }
            verified = true;
        }
        finally
        {
            Thread.setDefaultUncaughtExceptionHandler(handler);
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

    private static Set<Path> findWorkDirectories() throws Exception
    {
        try (final Stream<Path> paths = Files.list(Path.of(System.getProperty("java.io.tmpdir"))))
        {
            return paths.filter(path -> path.getFileName().toString().contains("-RetainedInvocationCase-"))
                    .collect(Collectors.toSet());
        }
    }

    @ConfigItem(name = "profile", value = "java-mms.1-0", jvm = true)
    @ConfigItem(name = "qpid.initialConfigurationLocation", value = "classpath:config-retained-invocations.json",
                jvm = true)
    @ConfigItem(name = "virtualhostnode.type", value = "JSON", jvm = true)
    @ConfigItem(name = "virtualhostnode.context.blueprint", value = "{\"type\":\"Memory\"}", jvm = true)
    public static class RetainedInvocationCase extends BrokerAdminUsingTestBase
    {
        @ParameterizedTest
        @ValueSource(ints = {1, 2, 3})
        void testRepeatedMethod(final int invocation) throws Exception
        {
            if (invocation == 1)
            {
                final Set<Path> directories = findWorkDirectories();
                directories.removeAll(_existingDirectories);
                assertEquals(1, directories.size());
                _workDirectory = directories.iterator().next();
            }
            else
            {
                final String failedVirtualHost = VIRTUAL_HOST_NAMES.get(0);
                final Path lockFile = _workDirectory.resolve(failedVirtualHost).resolve(failedVirtualHost + ".lck");
                try (final FileChannel channel = FileChannel.open(lockFile, StandardOpenOption.WRITE);
                     final FileLock lock = channel.tryLock())
                {
                    assertNotNull(lock, "The failed invocation's configuration store must be closed");
                }
            }
            VIRTUAL_HOST_NAMES.add(getFullTestName());
            getBrokerAdmin().createQueue("invocationQueue");
            getBrokerAdmin().putMessageOnQueue("invocationQueue", "message " + invocation);
            assertEquals(1, getBrokerAdmin().getQueueDepthMessages("invocationQueue"));
            if (invocation == 1)
            {
                fail("Deliberately retain the first invocation's virtual host");
            }
        }
    }
}
