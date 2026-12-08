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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import org.opentest4j.TestAbortedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Owns original diagnostic directories. The enclosing resource decides when runtime cleanup has completed
 * and calls {@link #finish(boolean)}; file deletion must not be registered as an independent closeable.
 */
public final class TestArtifacts
{
    private static final Logger LOGGER = LoggerFactory.getLogger(TestArtifacts.class);

    private final Set<Path> _directories = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean _retain = new AtomicBoolean();
    private final AtomicBoolean _finished = new AtomicBoolean();
    private final Path _publicationRoot;
    private Path _directoryList;

    public TestArtifacts()
    {
        this(Path.of(System.getProperty("java.io.tmpdir")));
    }

    public TestArtifacts(final Path publicationRoot)
    {
        _publicationRoot = Objects.requireNonNull(publicationRoot).toAbsolutePath().normalize();
    }

    public Path createDirectory(final String prefix) throws IOException
    {
        Files.createDirectories(_publicationRoot);
        return registerOwnedDirectory(Files.createTempDirectory(_publicationRoot, safeName(prefix) + "-"));
    }

    /** Registers a directory allocated exclusively for this owner, never a borrowed or shared directory. */
    public synchronized Path registerOwnedDirectory(final Path directory) throws IOException
    {
        if (_finished.get())
        {
            throw new IllegalStateException("Artifact ownership has already ended");
        }
        final Path owned = Objects.requireNonNull(directory).toRealPath();
        Files.createDirectories(_publicationRoot);
        final Path publicationRoot = _publicationRoot.toRealPath();
        if (!Files.isDirectory(owned) || owned.getParent() == null || publicationRoot.startsWith(owned) ||
                owned.toString().contains("\n") || owned.toString().contains("\r"))
        {
            throw new IllegalArgumentException("Not an exclusively owned artifact directory: " + directory);
        }
        _directories.add(owned);
        if (_directoryList == null)
        {
            _directoryList = Files.createTempFile(publicationRoot, "qpid-owned-artifacts-", ".paths");
        }
        final List<String> paths = getDirectories().stream().map(Path::toString).toList();
        Files.write(_directoryList, paths, StandardCharsets.UTF_8);
        return owned;
    }

    public void retain()
    {
        _retain.set(true);
    }

    public boolean isRetained()
    {
        return _retain.get();
    }

    public void recordFailure(final Throwable failure)
    {
        if (failure != null && !(failure instanceof TestAbortedException))
        {
            retain();
        }
    }

    public List<Path> getDirectories()
    {
        return _directories.stream().sorted(Comparator.comparing(Path::toString)).toList();
    }

    /** Called only after owned runtime resources and settings have finished their cleanup. */
    public void finish(final boolean cleanupEnabled) throws IOException
    {
        if (!_finished.compareAndSet(false, true))
        {
            return;
        }
        if (!cleanupEnabled)
        {
            retain();
        }
        if (isRetained())
        {
            getDirectories().forEach(path -> LOGGER.info("Preserving test artifacts in {}", path));
            return;
        }
        final List<Path> roots = new ArrayList<>();
        final List<Path> directories = _directories.stream()
                .sorted(Comparator.comparingInt(Path::getNameCount).thenComparing(Path::toString)).toList();
        for (final Path directory : directories)
        {
            if (roots.stream().noneMatch(directory::startsWith))
            {
                roots.add(directory);
            }
        }
        try
        {
            for (final Path directory : roots)
            {
                if (!Files.notExists(directory))
                {
                    TestFileUtils.deleteRecursively(directory);
                }
            }
            if (_directoryList != null)
            {
                Files.deleteIfExists(_directoryList);
            }
        }
        catch (IOException | RuntimeException e)
        {
            retain();
            LOGGER.warn("Artifact cleanup failed; preserving remaining directories {}", getDirectories(), e);
            throw e;
        }
    }

    public static String safeName(final String name)
    {
        final String safe = Objects.requireNonNull(name).replaceAll("[^A-Za-z0-9_-]", "_");
        return safe.isEmpty() ? "test" : safe.substring(0, Math.min(40, safe.length()));
    }
}
