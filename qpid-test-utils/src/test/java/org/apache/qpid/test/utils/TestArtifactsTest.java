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
package org.apache.qpid.test.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;
import org.opentest4j.TestAbortedException;

class TestArtifactsTest
{
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    private Path _directory;

    @Test
    void testOriginalExternalDirectoryIsPublishedAndDeletedWithOwner() throws Exception
    {
        final Path publication = Files.createDirectory(_directory.resolve("publication"));
        final Path external = Files.createDirectory(_directory.resolve("external"));
        final Path data = Files.writeString(external.resolve("data"), "diagnostic");
        final TestArtifacts owner = new TestArtifacts(publication);
        owner.registerOwnedDirectory(external);
        try (final Stream<Path> paths = Files.list(publication))
        {
            assertEquals(List.of(external.toRealPath().toString()),
                    Files.readAllLines(paths.findFirst().orElseThrow()));
        }
        assertTrue(Files.exists(data));
        owner.recordFailure(new TestAbortedException("Expected assumption"));
        owner.finish(true);
        owner.finish(true);
        assertFalse(Files.exists(external));
        try (final Stream<Path> paths = Files.list(publication))
        {
            assertEquals(0, paths.count());
        }
    }

    @Test
    void testFailurePreservesOriginalDirectories() throws Exception
    {
        final TestArtifacts owner = new TestArtifacts(Files.createDirectory(_directory.resolve("publication")));
        final Path root = owner.createDirectory("original");
        final Path data = Files.writeString(root.resolve("data"), "diagnostic");
        owner.recordFailure(new AssertionError("Test failed"));
        owner.finish(true);
        assertEquals("diagnostic", Files.readString(data));
        assertThrows(IllegalStateException.class, () -> owner.registerOwnedDirectory(root));
    }

    @Test
    void testSharedRootAndItsAncestorsCannotBeRegistered() throws Exception
    {
        final Path publication = Files.createDirectory(_directory.resolve("publication"));
        final TestArtifacts owner = new TestArtifacts(publication);
        assertThrows(IllegalArgumentException.class, () -> owner.registerOwnedDirectory(publication));
        assertThrows(IllegalArgumentException.class, () -> owner.registerOwnedDirectory(_directory));
        owner.finish(true);
        assertTrue(Files.isDirectory(publication));
    }
}
