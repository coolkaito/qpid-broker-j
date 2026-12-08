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

import java.io.IOException;
import java.lang.reflect.Method;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.extension.ExtensionContext;

import org.apache.qpid.test.utils.TestArtifacts;

/** One ordered cleanup boundary for the broker, settings, and original files of a test class. */
public final class BrokerClassResources implements AutoCloseable
{
    private final TestArtifacts _artifacts = new TestArtifacts();
    private final AtomicBoolean _closed = new AtomicBoolean();
    private final AtomicBoolean _runtimeStarted = new AtomicBoolean();
    private final AtomicBoolean _artifactsFinished = new AtomicBoolean();
    private final CompletableFuture<Throwable> _runtimeFinished = new CompletableFuture<>();
    private final AtomicInteger _invocations = new AtomicInteger();
    private final CopyOnWriteArrayList<BrokerInvocationResources> _active = new CopyOnWriteArrayList<>();
    private final Deque<AutoCloseable> _restorations = new ArrayDeque<>();
    private final Set<String> _overriddenProperties = new HashSet<>();
    private final Class<?> _testClass;
    private final ExtensionContext _context;
    private BrokerAdmin _admin;
    private boolean _cleanupEnabled;

    public BrokerClassResources(final Class<?> testClass, final ExtensionContext context)
    {
        _testClass = testClass;
        _context = context;
    }

    public void attach(final BrokerAdmin admin)
    {
        _admin = admin;
        admin.setClassResources(this);
    }

    public BrokerAdmin getAdmin()
    {
        return _admin;
    }

    public void start()
    {
        try
        {
            _admin.beforeTestClass(_testClass);
        }
        catch (RuntimeException | Error e)
        {
            recordFailure(e);
            try
            {
                close();
            }
            catch (RuntimeException | Error cleanup)
            {
                combine(e, cleanup);
            }
            throw e;
        }
    }

    public Path createDirectory(final String prefix) throws IOException
    {
        return _artifacts.createDirectory(prefix);
    }

    public void registerDirectory(final Path directory)
    {
        try
        {
            _artifacts.registerOwnedDirectory(directory);
        }
        catch (IOException e)
        {
            retain();
            throw new BrokerAdminException("Cannot register diagnostic directory " + directory, e);
        }
    }

    public void retain()
    {
        _artifacts.retain();
    }

    public boolean isRetained()
    {
        return _artifacts.isRetained();
    }

    public void recordFailure(final Throwable failure)
    {
        _artifacts.recordFailure(failure);
    }

    public void restoreAfterShutdown(final AutoCloseable restoration)
    {
        _restorations.push(restoration);
    }

    public void overrideProperty(final String name, final String value)
    {
        if (_overriddenProperties.add(name))
        {
            final String original = System.getProperty(name);
            restoreAfterShutdown(() ->
            {
                if (original == null)
                {
                    System.clearProperty(name);
                }
                else
                {
                    System.setProperty(name, original);
                }
            });
        }
        System.setProperty(name, value);
    }

    public BrokerInvocationResources invocation(final Method method, final String identity)
    {
        final String suffix = Integer.toUnsignedString(
                (identity == null ? method.toString() : identity).hashCode(), 36);
        final String name = TestArtifacts.safeName(_testClass.getSimpleName() + "_" + method.getName()) +
                "-" + _invocations.incrementAndGet() + "-" + suffix;
        final BrokerInvocationResources resources = new BrokerInvocationResources(this, _testClass, method, name);
        _active.add(resources);
        return resources;
    }

    void finished(final BrokerInvocationResources invocation)
    {
        _active.remove(invocation);
    }

    @Override
    public void close()
    {
        if (!_closed.compareAndSet(false, true))
        {
            return;
        }
        Throwable failure = finish(this::closeRuntime, null);
        failure = finish(this::finishArtifacts, failure);
        rethrow(failure);
    }

    /**
     * Finishes invocation cleanup, broker shutdown, output draining, and settings restoration without deleting files.
     */
    public void closeRuntime()
    {
        closeRuntime(Boolean.getBoolean("broker.clean.between.tests"));
    }

    private void closeRuntime(final boolean cleanupEnabled)
    {
        if (_runtimeStarted.compareAndSet(false, true))
        {
            _cleanupEnabled = cleanupEnabled;
            Throwable failure;
            try
            {
                failure = releaseRuntime();
            }
            catch (Throwable e)
            {
                retain();
                failure = e;
            }
            _runtimeFinished.complete(failure);
        }
        rethrow(_runtimeFinished.join());
    }

    private Throwable releaseRuntime()
    {
        if (_context != null)
        {
            _context.getExecutionException().ifPresent(this::recordFailure);
        }
        if (!_cleanupEnabled)
        {
            retain();
        }
        Throwable failure = null;
        for (final BrokerInvocationResources invocation : _active)
        {
            failure = finish(invocation, failure);
        }
        if (_admin != null)
        {
            failure = finish(() -> _admin.finishClassRuntime(_testClass), failure);
        }
        while (!_restorations.isEmpty())
        {
            failure = finish(_restorations.pop(), failure);
        }
        if (failure != null)
        {
            retain();
        }
        return failure;
    }

    /** Finalizes files only after runtime cleanup has completed; callers may still request retention between phases. */
    public void finishArtifacts() throws IOException
    {
        if (!_runtimeFinished.isDone())
        {
            throw new IllegalStateException("Runtime cleanup must complete before finalizing artifacts");
        }
        _runtimeFinished.join();
        if (_artifactsFinished.compareAndSet(false, true))
        {
            _closed.set(true);
            _artifacts.finish(_cleanupEnabled);
        }
    }

    /** Finishes every runtime before allowing deletion, propagating any failure or retention request to the group. */
    public static void closeAll(final Collection<BrokerClassResources> resources,
                                final Executor executor,
                                final Duration timeout)
    {
        final List<BrokerClassResources> owners = List.copyOf(resources);
        Objects.requireNonNull(executor, "executor");
        Objects.requireNonNull(timeout, "timeout");
        // All members must use the effective policy before any member restores overridden properties.
        final boolean cleanupEnabled = Boolean.getBoolean("broker.clean.between.tests");
        final List<CompletableFuture<Throwable>> shutdowns = new ArrayList<>();
        Throwable failure = null;
        for (final BrokerClassResources owner : owners)
        {
            try
            {
                shutdowns.add(CompletableFuture.supplyAsync(() -> runtimeFailure(owner, cleanupEnabled), executor));
            }
            catch (RuntimeException e)
            {
                failure = combine(failure, e);
                shutdowns.add(CompletableFuture.completedFuture(runtimeFailure(owner, cleanupEnabled)));
            }
        }
        boolean runtimeFinished = false;
        try
        {
            CompletableFuture.allOf(shutdowns.toArray(CompletableFuture[]::new))
                    .get(timeout.toNanos(), TimeUnit.NANOSECONDS);
            runtimeFinished = true;
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
            failure = combine(failure, new BrokerAdminException("Interrupted while shutting down brokers", e));
        }
        catch (ExecutionException | TimeoutException e)
        {
            failure = combine(failure, new BrokerAdminException("Cannot finish broker group shutdown", e));
        }
        catch (RuntimeException | Error e)
        {
            failure = combine(failure, e);
        }
        if (runtimeFinished)
        {
            for (final CompletableFuture<Throwable> shutdown : shutdowns)
            {
                failure = combine(failure, shutdown.join());
            }
        }
        if (failure != null || owners.stream().anyMatch(BrokerClassResources::isRetained))
        {
            owners.forEach(BrokerClassResources::retain);
        }
        if (runtimeFinished)
        {
            for (final BrokerClassResources owner : owners)
            {
                try
                {
                    owner.finishArtifacts();
                }
                catch (Throwable e)
                {
                    owners.forEach(BrokerClassResources::retain);
                    failure = combine(failure, e);
                }
            }
        }
        rethrow(failure);
    }

    private static Throwable runtimeFailure(final BrokerClassResources owner, final boolean cleanupEnabled)
    {
        try
        {
            owner.closeRuntime(cleanupEnabled);
            return null;
        }
        catch (Throwable e)
        {
            return e;
        }
    }

    private Throwable finish(final AutoCloseable resource, final Throwable previous)
    {
        try
        {
            resource.close();
            return previous;
        }
        catch (Throwable e)
        {
            retain();
            return combine(previous, e);
        }
    }

    static Throwable combine(final Throwable previous, final Throwable next)
    {
        if (next == null)
        {
            return previous;
        }
        if (previous == null)
        {
            return next;
        }
        if (previous != next)
        {
            previous.addSuppressed(next);
        }
        return previous;
    }

    static void rethrow(final Throwable failure)
    {
        if (failure instanceof Error error)
        {
            throw error;
        }
        if (failure instanceof RuntimeException exception)
        {
            throw exception;
        }
        if (failure != null)
        {
            throw new BrokerAdminException("Test resource cleanup failed", failure);
        }
    }
}
