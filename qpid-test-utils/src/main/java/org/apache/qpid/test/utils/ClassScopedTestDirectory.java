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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/** Owns original invocation files until the class has finished. Register one static instance per class. */
public final class ClassScopedTestDirectory implements BeforeAllCallback, TestFailureHandler
{
    private final BooleanSupplier _retain;
    private Path _directory;

    public ClassScopedTestDirectory()
    {
        this(() -> false);
    }

    public ClassScopedTestDirectory(final BooleanSupplier retain)
    {
        _retain = Objects.requireNonNull(retain);
    }

    @Override
    public void beforeAll(final ExtensionContext context) throws IOException
    {
        final DirectoryResources resources = new DirectoryResources(context);
        context.getStore(ExtensionContext.Namespace.create(ClassScopedTestDirectory.class, this))
                .put(DirectoryResources.class, resources);
        _directory = resources._artifacts.createDirectory(context.getRequiredTestClass().getSimpleName());
    }

    public Path getDirectory()
    {
        return Objects.requireNonNull(_directory, "The test class has not started");
    }

    public Path createDirectory(final String invocation) throws IOException
    {
        return Files.createTempDirectory(getDirectory(), TestArtifacts.safeName(invocation) + "-");
    }

    @Override
    public void recordFailure(final ExtensionContext context, final Throwable failure)
    {
        context.getStore(ExtensionContext.Namespace.create(ClassScopedTestDirectory.class, this))
                .get(DirectoryResources.class, DirectoryResources.class)._artifacts.recordFailure(failure);
    }

    private final class DirectoryResources implements AutoCloseable
    {
        private final TestArtifacts _artifacts = new TestArtifacts();
        private final ExtensionContext _context;

        private DirectoryResources(final ExtensionContext context)
        {
            _context = context;
        }

        @Override
        public void close() throws IOException
        {
            _context.getExecutionException().ifPresent(_artifacts::recordFailure);
            try
            {
                if (_retain.getAsBoolean())
                {
                    _artifacts.retain();
                }
            }
            catch (RuntimeException | Error e)
            {
                _artifacts.retain();
                throw e;
            }
            _artifacts.finish(true);
        }
    }
}
