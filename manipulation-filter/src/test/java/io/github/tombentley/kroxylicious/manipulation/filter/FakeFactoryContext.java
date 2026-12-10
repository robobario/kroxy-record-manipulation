/*
 * Copyright Record Manipulation Contributors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.github.tombentley.kroxylicious.manipulation.filter;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

import io.kroxylicious.proxy.filter.FilterDispatchExecutor;
import io.kroxylicious.proxy.filter.FilterFactoryContext;
import io.kroxylicious.proxy.plugin.UnknownPluginInstanceException;

/**
 * A {@link FilterFactoryContext} that resolves plugin instances from explicit registrations (no classpath scanning)
 * and a same-thread {@link FilterDispatchExecutor}, so the filter can be driven without a proxy.
 */
final class FakeFactoryContext implements FilterFactoryContext {

    private final Map<Class<?>, Map<String, Object>> plugins = new HashMap<>();

    FakeFactoryContext with(Class<?> pluginClass, String name, Object instance) {
        plugins.computeIfAbsent(pluginClass, k -> new HashMap<>()).put(name, instance);
        return this;
    }

    @Override
    public FilterDispatchExecutor filterDispatchExecutor() {
        return new InlineFilterDispatchExecutor();
    }

    @Override
    public <P> P pluginInstance(Class<P> pluginClass, String implementationName) {
        Object found = plugins.getOrDefault(pluginClass, Map.of()).get(implementationName);
        if (found == null) {
            throw new UnknownPluginInstanceException(
                    "Unknown " + pluginClass.getSimpleName() + " plugin instance for name '" + implementationName + "'");
        }
        return pluginClass.cast(found);
    }

    @Override
    public <P> Set<String> pluginImplementationNames(Class<P> pluginClass) {
        return Set.copyOf(plugins.getOrDefault(pluginClass, Map.of()).keySet());
    }

    /**
     * A same-thread {@link FilterDispatchExecutor}: everything runs inline, the thread is always "the
     * dispatch thread", and the executor cannot be shut down (like the real one).
     */
    private static final class InlineFilterDispatchExecutor implements FilterDispatchExecutor {

        @Override
        public boolean isInFilterDispatchThread() {
            return true;
        }

        @Override
        public <T> CompletionStage<T> completeOnFilterDispatchThread(CompletionStage<T> stage) {
            return stage;
        }

        @Override
        public void execute(Runnable command) {
            command.run();
        }

        @Override
        public void shutdown() {
            throw new IllegalStateException("The filter dispatch thread cannot be shut down");
        }

        @Override
        public List<Runnable> shutdownNow() {
            throw new IllegalStateException("The filter dispatch thread cannot be shut down");
        }

        @Override
        public boolean isShutdown() {
            return false;
        }

        @Override
        public boolean isTerminated() {
            return false;
        }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) {
            return true;
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            throw new UnsupportedOperationException("test executor does not support scheduling");
        }

        @Override
        public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
            throw new UnsupportedOperationException("test executor does not support scheduling");
        }

        @Override
        public ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long initialDelay, long period, TimeUnit unit) {
            throw new UnsupportedOperationException("test executor does not support scheduling");
        }

        @Override
        public ScheduledFuture<?> scheduleWithFixedDelay(Runnable command, long initialDelay, long delay, TimeUnit unit) {
            throw new UnsupportedOperationException("test executor does not support scheduling");
        }

        @Override
        public <T> Future<T> submit(java.util.concurrent.Callable<T> task) {
            try {
                return CompletableFuture.completedFuture(task.call());
            }
            catch (Exception e) {
                CompletableFuture<T> failed = new CompletableFuture<>();
                failed.completeExceptionally(e);
                return failed;
            }
        }

        @Override
        public <T> Future<T> submit(Runnable task, T result) {
            task.run();
            return CompletableFuture.completedFuture(result);
        }

        @Override
        public Future<?> submit(Runnable task) {
            task.run();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public <T> List<Future<T>> invokeAll(java.util.Collection<? extends Callable<T>> tasks) {
            List<Future<T>> futures = new ArrayList<>(tasks.size());
            for (var task : tasks) {
                try {
                    futures.add(CompletableFuture.completedFuture(task.call()));
                }
                catch (Exception e) {
                    CompletableFuture<T> failed = new CompletableFuture<>();
                    failed.completeExceptionally(e);
                    futures.add(failed);
                }
            }
            return futures;
        }

        @Override
        public <T> List<Future<T>> invokeAll(java.util.Collection<? extends Callable<T>> tasks,
                                             long timeout, TimeUnit unit) {
            return invokeAll(tasks);
        }

        @Override
        public <T> T invokeAny(java.util.Collection<? extends Callable<T>> tasks) {
            throw new UnsupportedOperationException("test executor does not support invokeAny");
        }

        @Override
        public <T> T invokeAny(java.util.Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit) {
            throw new UnsupportedOperationException("test executor does not support invokeAny");
        }
    }
}
