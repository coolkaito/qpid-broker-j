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
package org.apache.qpid.test.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.testkit.engine.EngineExecutionResults;
import org.junit.platform.testkit.engine.EngineTestKit;

@ExtendWith(QpidUnitTestExtension.class)
class ClassScopedTestDirectoryTest
{
    private static final List<Path> INVOCATIONS = new ArrayList<>();
    private static String _phase;
    private static int _invocation;

    @ParameterizedTest
    @ValueSource(strings = {"success", "test", "beforeEach", "afterEach", "beforeAll", "afterAll", "abort", "retain"})
    void testClassScopedRetention(final String phase) throws Exception
    {
        _phase = phase;
        _invocation = 0;
        INVOCATIONS.clear();
        final EngineExecutionResults results = EngineTestKit.engine("junit-jupiter")
                .selectors(selectClass(DirectoryCase.class)).execute();
        final Path directory = DirectoryCase.DIRECTORIES.getDirectory();
        final boolean retain = !"success".equals(phase) && !"abort".equals(phase);
        if ("beforeAll".equals(phase) || "afterAll".equals(phase))
        {
            results.containerEvents().assertStatistics(statistics -> statistics.failed(1));
        }
        else if ("abort".equals(phase))
        {
            results.testEvents().assertStatistics(statistics -> statistics.aborted(1).succeeded(1).failed(0));
        }
        else if ("success".equals(phase) || "retain".equals(phase))
        {
            results.testEvents().assertStatistics(statistics -> statistics.succeeded(2).failed(0));
        }
        else
        {
            results.testEvents().assertStatistics(statistics -> statistics.failed(1).succeeded(1));
        }
        assertEquals(retain, Files.exists(directory));
        if (INVOCATIONS.size() == 2)
        {
            assertEquals(2, INVOCATIONS.stream().distinct().count());
        }
        if (retain)
        {
            for (final Path invocation : INVOCATIONS)
            {
                assertTrue(Files.exists(invocation.resolve("artifact.txt")));
            }
            assertTrue(directory.toAbsolutePath().normalize()
                    .startsWith(Path.of(System.getProperty("java.io.tmpdir")).toAbsolutePath().normalize()));
            TestFileUtils.deleteRecursively(directory);
        }
    }

    public static class DirectoryCase
    {
        @RegisterExtension
        static final ClassScopedTestDirectory DIRECTORIES =
                new ClassScopedTestDirectory(() -> "retain".equals(_phase));

        @BeforeAll
        static void beforeAll()
        {
            failAt("beforeAll");
        }

        @BeforeEach
        void beforeEach() throws Exception
        {
            _invocation++;
            final Path directory = DIRECTORIES.createDirectory("same-method");
            INVOCATIONS.add(directory);
            Files.writeString(directory.resolve("artifact.txt"), "diagnostic " + _invocation);
            if (_invocation == 1)
            {
                failAt("beforeEach");
            }
        }

        @ParameterizedTest
        @ValueSource(ints = {1, 2})
        void testBody(final int invocation)
        {
            if (invocation == 1)
            {
                assumeTrue(!"abort".equals(_phase), "Expected assumption abort");
                failAt("test");
            }
        }

        @AfterEach
        void afterEach()
        {
            if (_invocation == 1)
            {
                failAt("afterEach");
            }
        }

        @AfterAll
        static void afterAll()
        {
            failAt("afterAll");
        }

        private static void failAt(final String phase)
        {
            if (phase.equals(_phase))
            {
                fail("Deliberate " + phase + " failure");
            }
        }
    }
}
