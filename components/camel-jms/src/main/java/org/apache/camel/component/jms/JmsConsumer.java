/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.camel.component.jms;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

import jakarta.jms.Connection;
import jakarta.jms.ConnectionFactory;

import org.apache.camel.FailedToCreateConsumerException;
import org.apache.camel.Processor;
import org.apache.camel.RuntimeCamelException;
import org.apache.camel.Suspendable;
import org.apache.camel.api.management.ManagedAttribute;
import org.apache.camel.api.management.ManagedResource;
import org.apache.camel.support.DefaultConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.task.SyncTaskExecutor;
import org.springframework.core.task.TaskExecutor;
import org.springframework.jms.listener.AbstractMessageListenerContainer;
import org.springframework.jms.listener.DefaultMessageListenerContainer;
import org.springframework.jms.listener.SimpleMessageListenerContainer;
import org.springframework.jms.support.JmsUtils;

/**
 * A {@link org.apache.camel.Consumer} which uses Spring's {@link AbstractMessageListenerContainer} implementations to
 * consume JMS messages.
 *
 * @see DefaultJmsMessageListenerContainer
 * @see SimpleJmsMessageListenerContainer
 */
@ManagedResource(description = "Managed JMS Consumer")
public class JmsConsumer extends DefaultConsumer implements Suspendable {

    private static final Logger LOG = LoggerFactory.getLogger(JmsConsumer.class);
    // the least time to wait for a listener container to stop (also once the waiting thread is interrupted)
    private static final long MIN_STOP_WAIT = 100;
    private static final String STILL_PROCESSING = "did not end in time, as it still processes messages";
    private static final String NO_ANSWER = ": the JMS client may be waiting for a broker that does not answer";

    private volatile AbstractMessageListenerContainer listenerContainer;
    private volatile EndpointMessageListener messageListener;
    private volatile boolean initialized;
    private volatile ExecutorService executorService;
    private volatile boolean shutdownExecutorService;
    // makes the ownership check of the asynchronous start task atomic with the detach in doStop, and its status
    // checks with doResume
    private final Lock containerLock = new ReentrantLock();
    // guarded by containerLock: doStart counted the current listener container as running on the endpoint
    private boolean listenerContainerCounted;
    // guarded by containerLock: an asynchronous start task of the current listener container has not checked the
    // status of the consumer yet
    private boolean asyncStartPending;
    // guarded by containerLock: a suspend gave up waiting for the listener container that this consumer had started,
    // so a resume starts the next one (also without auto startup), as it starts the one a suspend keeps
    private boolean startOnResume;
    // the stop in the background of a listener container that this consumer detached
    private volatile CompletableFuture<Void> detachedContainerStop;

    public JmsConsumer(JmsEndpoint endpoint, Processor processor, AbstractMessageListenerContainer listenerContainer) {
        super(endpoint, processor);
        this.listenerContainer = listenerContainer;
        this.listenerContainer.setMessageListener(getEndpointMessageListener());
    }

    @Override
    public JmsEndpoint getEndpoint() {
        return (JmsEndpoint) super.getEndpoint();
    }

    public AbstractMessageListenerContainer getListenerContainer() throws Exception {
        if (listenerContainer == null) {
            createMessageListenerContainer();
        }
        return listenerContainer;
    }

    public EndpointMessageListener getEndpointMessageListener() {
        if (messageListener == null) {
            createMessageListener(getEndpoint(), getProcessor());
        }
        return messageListener;
    }

    protected void createMessageListener(JmsEndpoint endpoint, Processor processor) {
        messageListener = new EndpointMessageListener(this, endpoint, processor);
        getEndpoint().getConfiguration().configureMessageListener(messageListener);
        messageListener.setBinding(endpoint.getBinding());
        messageListener.setAsync(endpoint.getConfiguration().isAsyncConsumer());
    }

    protected void createMessageListenerContainer() throws Exception {
        listenerContainer = getEndpoint().createMessageListenerContainer();
        getEndpoint().configureListenerContainer(listenerContainer, this);
        listenerContainer.setMessageListener(getEndpointMessageListener());
    }

    /**
     * Sets the {@link ExecutorService} the {@link AbstractMessageListenerContainer} is using (if any).
     * <p/>
     * The {@link AbstractMessageListenerContainer} may use a private thread pool, and then when this consumer is
     * stopped, we need to shutdown this thread pool as well, to clean up all resources. If a shared thread pool is used
     * by the {@link AbstractMessageListenerContainer} then the lifecycle of that shared thread pool is handled
     * elsewhere (not by this consumer); and therefore the <tt>shutdownExecutorService</tt> parameter should be
     * <tt>false</tt>.
     *
     * @param executorService         the thread pool
     * @param shutdownExecutorService whether to shutdown the thread pool when this consumer stops
     */
    void setListenerContainerExecutorService(ExecutorService executorService, boolean shutdownExecutorService) {
        this.executorService = executorService;
        this.shutdownExecutorService = shutdownExecutorService;
    }

    /**
     * Starts the JMS listener container
     * <p/>
     * Can be used to start this consumer later if it was configured to not auto startup.
     */
    public void startListenerContainer() {
        startListenerContainer(listenerContainer);
    }

    private void startListenerContainer(AbstractMessageListenerContainer container) {
        LOG.trace("Starting listener container {} on destination {}", container, getDestinationName(container));
        container.start();
        LOG.debug("Started listener container {} on destination {}", container, getDestinationName(container));
    }

    /**
     * Pre tests the connection before starting the listening.
     * <p/>
     * In case of connection failure the exception is thrown which prevents Camel from starting.
     *
     * @throws FailedToCreateConsumerException is thrown if testing the connection failed
     */
    protected void testConnectionOnStartup() throws FailedToCreateConsumerException {
        testConnectionOnStartup(listenerContainer);
    }

    private void testConnectionOnStartup(AbstractMessageListenerContainer container) throws FailedToCreateConsumerException {
        try {
            LOG.debug("Testing JMS Connection on startup for destination: {}", getDestinationName(container));
            ConnectionFactory connectionfactory = container.getConnectionFactory();
            if (connectionfactory != null) {
                Connection con = connectionfactory.createConnection();
                JmsUtils.closeConnection(con);
            } else {
                LOG.error("connection factory is null");
                throw new IllegalStateException("connection factory is null");
            }
            LOG.debug("Successfully tested JMS Connection on startup for destination: {}", getDestinationName(container));
        } catch (Exception e) {
            String msg = "Cannot get JMS Connection on startup for destination " + getDestinationName(container);
            throw new FailedToCreateConsumerException(getEndpoint(), msg, e);
        }
    }

    /**
     * Suspends this consumer. For a thread that processes a message of this consumer (such as for a route policy),
     * there is nothing to do while another thread suspends or stops the consumer. It does not wait for that thread,
     * which can hold the lock of this service until the message is processed.
     */
    @Override
    public void suspend() {
        changeUnless(() -> isSuspending() || isStopping(), super::suspend);
    }

    /**
     * Stops this consumer. As for {@link #suspend()}, a thread that processes a message of this consumer does not wait
     * for another thread that already stops it.
     */
    @Override
    public void stop() {
        changeUnless(this::isStopping, super::stop);
    }

    private void changeUnless(BooleanSupplier alreadyChanging, Runnable change) {
        if (!EndpointMessageListener.isProcessingOnCurrentThread(this)) {
            change.run();
            return;
        }
        try {
            while (!lock.tryLock(100, TimeUnit.MILLISECONDS)) {
                if (alreadyChanging.getAsBoolean()) {
                    LOG.debug("Another thread already suspends or stops the consumer of {}", getEndpoint());
                    return;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        try {
            change.run();
        } finally {
            lock.unlock();
        }
    }

    @Override
    protected void doStart() throws Exception {
        super.doStart();
        createAndStartListenerContainer(false);
    }

    /**
     * Creates the listener container (unless there is one), counts it as running on the endpoint, and initializes and
     * starts it.
     *
     * @param start whether to start the listener container also when auto startup is disabled
     */
    private void createAndStartListenerContainer(boolean start) throws Exception {
        // create listener container
        if (listenerContainer == null) {
            createMessageListenerContainer();
        }
        final AbstractMessageListenerContainer container = listenerContainer;
        warnIfTopicConsumersDoNotShareSubscription(container);
        getEndpoint().onListenerContainerStarting();
        containerLock.lock();
        try {
            listenerContainerCounted = true;
        } finally {
            containerLock.unlock();
        }
        prepareAndStartListenerContainer(container, getEndpoint().getConfiguration().isAsyncStartListener(), start);
    }

    /**
     * Initializes and starts the listener container, in a task of the component's async start/stop thread pool when
     * async is true, otherwise on the calling thread.
     *
     * @param start whether to start the listener container also when auto startup is disabled
     */
    private void prepareAndStartListenerContainer(AbstractMessageListenerContainer container, boolean async, boolean start) {
        if (!async) {
            prepareAndStartListenerContainer(container, start);
            return;
        }
        containerLock.lock();
        try {
            asyncStartPending = true;
        } finally {
            containerLock.unlock();
        }
        getEndpoint().getAsyncStartStopExecutorService().submit(new Runnable() {
            @Override
            public void run() {
                try {
                    prepareAndStartListenerContainer(container, start);
                } catch (Exception e) {
                    LOG.warn("Error starting listener container on destination: {}. This exception will be ignored.",
                            getDestinationName(container), e);
                }
            }

            @Override
            public String toString() {
                return "AsyncStartListenerTask[" + getDestinationName(container) + "]";
            }
        });
    }

    protected void prepareAndStartListenerContainer() {
        prepareAndStartListenerContainer(listenerContainer, false);
    }

    /**
     * On a topic, each consumer of the listener container is a subscriber of its own, unless the subscription is
     * shared: with more than one consumer, every message is processed once per consumer.
     */
    private void warnIfTopicConsumersDoNotShareSubscription(AbstractMessageListenerContainer container) {
        if (!container.isPubSubDomain() || container.isSubscriptionShared()) {
            return;
        }
        int min;
        int max;
        if (container instanceof DefaultMessageListenerContainer dmlc) {
            min = dmlc.getConcurrentConsumers();
            max = dmlc.getMaxConcurrentConsumers();
        } else if (container instanceof SimpleMessageListenerContainer) {
            // the simple container does not scale: it uses maxConcurrentConsumers when set
            JmsConfiguration configuration = getEndpoint().getConfiguration();
            min = Math.max(configuration.getConcurrentConsumers(), configuration.getMaxConcurrentConsumers());
            max = min;
        } else {
            return;
        }
        if (max <= 1) {
            return;
        }
        String consumers = min == max ? String.valueOf(max) : "up to " + max;
        String effect = container.isSubscriptionDurable()
                ? "a durable subscription that is not shared accepts only one consumer"
                : "each consumer has its own subscription, so every message is processed " + consumers + " times";
        LOG.warn("The consumer on topic {} has {} concurrent consumers without a shared subscription: {}."
                 + " Set subscriptionShared=true (JMS 2.0) with a subscriptionName to share the messages between the consumers,"
                 + " or use a single consumer (concurrentConsumers=1 and no maxConcurrentConsumers).",
                getDestinationName(container), consumers, effect);
    }

    /**
     * @param startAnyway whether to start the listener container also when auto startup is disabled
     */
    private void prepareAndStartListenerContainer(AbstractMessageListenerContainer container, boolean startAnyway) {
        if (listenerContainer != container) {
            // an early exit without the lock: the check that decides is the one under containerLock below.
            // The consumer was stopped (and maybe started again with a new listener container) before this
            // asynchronous start task ran
            LOG.debug("Not starting listener container {} on destination {} as the consumer no longer uses it", container,
                    getDestinationName(container));
            return;
        }

        // only start listener if auto start is enabled or we are explicit invoking start later
        boolean autoStart = startAnyway || initialized || getEndpoint().isAutoStartup();
        boolean start = false;
        try {
            // initialize only once: every initialization of a DefaultMessageListenerContainer schedules another
            // concurrentConsumers invokers. The container is already active when an earlier start of it failed
            // (testConnectionOnStartup) and the consumer was suspended and resumed
            if (!container.isActive()) {
                container.afterPropertiesSet();
            }

            containerLock.lock();
            try {
                if (listenerContainer == container) {
                    // a consumer suspended before this point is started by doResume, and so is one suspended and
                    // resumed after it: doResume starts the container itself once initialized is true
                    start = autoStart && !isSuspendingOrSuspended();
                    // mark as initialized after the auto-startup check
                    initialized = true;
                    asyncStartPending = false;
                }
            } finally {
                containerLock.unlock();
            }

            if (start) {
                // should we pre test connections before starting?
                if (getEndpoint().isTestConnectionOnStartup()) {
                    testConnectionOnStartup(container);
                }
                startListenerContainer(container);
            }
        } catch (RuntimeException e) {
            containerLock.lock();
            try {
                if (listenerContainer == container) {
                    // the start did not complete: a resume starts the same listener container again
                    initialized = false;
                    asyncStartPending = false;
                }
            } finally {
                containerLock.unlock();
            }
            throw e;
        }

        boolean suspended = false;
        boolean detached = true;
        containerLock.lock();
        try {
            if (listenerContainer == container) {
                startOnResume = false;
                detached = false;
                suspended = start && isSuspendingOrSuspended();
            }
        } finally {
            containerLock.unlock();
        }
        if (suspended) {
            // suspended while this task was starting the container, and doSuspend may have run before
            // container.start(): stop it here, and start it again when the consumer was resumed meanwhile
            LOG.debug("Stopping listener container {} on destination {} as the consumer was suspended",
                    container, getDestinationName(container));
            container.stop();
            startIfResumed(container);
        }
        if (!detached) {
            return;
        }
        // the consumer was stopped while this task was starting the container, and its stop may have run before
        // container.start(): stop and destroy it here
        LOG.debug("Stopping listener container {} on destination {} as the consumer was stopped while starting it",
                container, getDestinationName(container));
        try {
            container.stop();
        } finally {
            container.destroy();
        }
    }

    /**
     * Stops and destroys the listener container of this consumer, which creates a new one when it is started again.
     */
    protected void stopAndDestroyListenerContainer() {
        DetachedListenerContainer detached = detachListenerContainer();
        if (detached != null) {
            stopAndDestroyListenerContainer(detached);
        }
    }

    /**
     * Takes the listener container (and its private thread pool) away from this consumer, so a later start creates a
     * new one and the (possibly asynchronous) stop of this one cannot touch it.
     */
    private DetachedListenerContainer detachListenerContainer() {
        containerLock.lock();
        try {
            // a later start creates the listener container, and starts it, as the first start did
            initialized = false;
            startOnResume = false;
            return doDetachListenerContainer();
        } finally {
            containerLock.unlock();
        }
    }

    /**
     * Takes the given listener container away from this consumer, when a suspend closes its JMS consumers
     * ({@link #isClosedOnSuspend}), or when its stop for a suspend did not end in time. A resume creates a new listener
     * container, and starts it when this one was started (also without auto startup), as it starts the one it keeps
     * after a suspend that ended in time.
     */
    private DetachedListenerContainer detachSuspendedListenerContainer(AbstractMessageListenerContainer container) {
        containerLock.lock();
        try {
            if (listenerContainer != container) {
                return null;
            }
            startOnResume = startOnResume || initialized;
            initialized = false;
            return doDetachListenerContainer();
        } finally {
            containerLock.unlock();
        }
    }

    private DetachedListenerContainer doDetachListenerContainer() {
        AbstractMessageListenerContainer container = listenerContainer;
        if (container == null) {
            return null;
        }
        DetachedListenerContainer answer = new DetachedListenerContainer(
                container, executorService, shutdownExecutorService, listenerContainerCounted,
                new AtomicBoolean(), new AtomicBoolean());
        // null container and listener so they are fully re created if this consumer is restarted
        // then we will use updated configuration from jms endpoint that may have been managed using JMX
        listenerContainer = null;
        messageListener = null;
        // the detached listener container is no longer counted once it is destroyed, and its start task (if any) no
        // longer starts it
        listenerContainerCounted = false;
        asyncStartPending = false;
        executorService = null;
        return answer;
    }

    private void stopAndDestroyListenerContainer(DetachedListenerContainer detached) {
        try {
            detached.container().stop();
        } catch (RuntimeException | Error e) {
            // also when stop fails (a SimpleMessageListenerContainer does not swallow a failing Connection.stop()),
            // and the failure of the stop is the one thrown
            try {
                destroyListenerContainer(detached);
            } catch (RuntimeException | Error destroyFailure) {
                if (destroyFailure != e) {
                    e.addSuppressed(destroyFailure);
                }
            }
            throw e;
        }
        detached.stopped().set(true);
        destroyListenerContainer(detached);
    }

    private void destroyListenerContainer(DetachedListenerContainer detached) {
        try {
            detached.container().destroy();
        } finally {
            if (detached.counted()) {
                getEndpoint().onListenerContainerStopped();
            }
            // shutdown thread pool if listener container was using a private thread pool
            ExecutorService pool = detached.executorService();
            if (detached.shutdownExecutorService() && pool != null) {
                if (detached.poolReleased().compareAndSet(false, true)) {
                    getEndpoint().getCamelContext().getExecutorServiceManager().shutdownNow(pool);
                } else {
                    // released (and so no longer managed) when the consumer gave up waiting for the stop
                    pool.shutdownNow();
                }
            }
        }
    }

    /**
     * Stops the listener container for a suspend, or stops and destroys the one that a stop of this consumer detached,
     * on a thread of the component, and waits for it at most the time to wait for a thread pool to shut down
     * ({@code ExecutorServiceManager.getShutdownAwaitTermination()}, 10 seconds by default).
     * <p/>
     * The stop of a listener container stops its JMS connection, and a JMS client may not return from that call before
     * a timeout of its own elapses when the broker does not answer (the call timeout of ActiveMQ Artemis, 30 seconds by
     * default), whether the thread is interrupted or not. When the wait ends before the stop (the time elapsed, or the
     * waiting thread was interrupted), the listener container is no longer used by this consumer: its stop goes on in
     * the background, and it is destroyed once it stopped.
     * <p/>
     * A JMS client also stops a connection only once the message listeners it is calling return: with a simple listener
     * container and no thread pool, that is the route. So the consumer then waits as long as the listener container
     * processes messages, and the time above after the last one. Once the connection is stopped, which a pooled
     * connection does not wait for, the consumer waits the time above, and the listener container is destroyed after
     * the last message.
     * <p/>
     * A suspend or stop from a thread that processes a message of the listener container stops it on that thread,
     * unless {@link #stopAfterMessageListener} applies.
     *
     * @param  operation the operation of this consumer that stops the listener container, for the log
     * @param  container the listener container
     * @param  detached  the listener container that a stop or a suspend of this consumer detached, to stop and destroy
     *                   (null for a suspend that keeps it)
     * @return           false when the listener container still processes messages: a stop then also stops the
     *                   processor after them, as the processor would fail them
     */
    private boolean stopWithinBound(
            String operation, AbstractMessageListenerContainer container, DetachedListenerContainer detached) {
        Runnable stop = detached != null ? () -> stopAndDestroyListenerContainer(detached) : container::stop;
        if (getEndpoint().getComponent() == null
                || EndpointMessageListener.isProcessingOnCurrentThread(container.getMessageListener())) {
            // no thread pool to run the stop on, or from the message listener: stop the listener container on this thread
            stop.run();
            return true;
        }
        // whether this thread still waits for the stop: the first of the two that sets it to false (this thread when it
        // gives up waiting, or the stop when it ends) completes the stop
        AtomicBoolean waiting = new AtomicBoolean(true);
        // for a suspend: the listener container that this thread detached when it gave up waiting, which the stop
        // destroys once it returns
        CompletableFuture<DetachedListenerContainer> givenUp = new CompletableFuture<>();
        CompletableFuture<Void> future;
        try {
            future = CompletableFuture.runAsync(() -> stopInBackground(container, stop, waiting, givenUp),
                    getEndpoint().getComponent().getStopListenerContainerExecutorService());
        } catch (RejectedExecutionException e) {
            // the component stopped meanwhile: as before, on this thread
            stop.run();
            return true;
        }

        String reason = awaitStop(future, container, detached);
        if (reason == null) {
            return true;
        }
        if (!waiting.compareAndSet(true, false)) {
            // the stop ended meanwhile
            joinStop(future);
            return true;
        }
        DetachedListenerContainer abandoned = null;
        try {
            // a suspend that did not end in time: this consumer no longer uses the listener container
            abandoned = detached != null ? detached : detachSuspendedListenerContainer(container);
            if (abandoned != null && abandoned.shutdownExecutorService() && abandoned.executorService() != null
                    && abandoned.poolReleased().compareAndSet(false, true)) {
                // the threads of its private thread pool end once the listener container is destroyed: the pool takes
                // no new task, and the ExecutorServiceManager no longer waits for it when the CamelContext stops
                getEndpoint().getCamelContext().getExecutorServiceManager().shutdown(abandoned.executorService());
            }
        } finally {
            givenUp.complete(detached != null ? null : abandoned);
        }
        LOG.warn("The {} of the consumer on destination {} {}. The listener container is stopped and destroyed in the"
                 + " background, and the consumer creates a new one when it is resumed or started again.",
                operation, getDestinationName(container), reason);
        if (STILL_PROCESSING.equals(reason)) {
            detachedContainerStop = future;
            future.whenComplete((ended, failure) -> stopProcessorIfStopped());
            return false;
        }
        return true;
    }

    /**
     * Stops the listener container on a thread of the component without waiting for it, when the JMS client called the
     * current thread to process a message (such as for a route policy that suspends the consumer when an exchange is
     * done). The JMS client stops the connection once this thread returns from the message listener. On this thread, it
     * does not stop it (ActiveMQ Artemis refuses the call, which the listener container ignores), and the messages that
     * it then still delivers would be lost.
     *
     * @param  detached the listener container that a stop or a suspend of this consumer detached, to stop and destroy
     *                  (null for a suspend that keeps it)
     * @return          whether the listener container is stopped this way. A stop then also stops the processor at its
     *                  end, as the processor would fail the messages that the JMS client still delivers.
     */
    private boolean stopAfterMessageListener(
            AbstractMessageListenerContainer container, DetachedListenerContainer detached) {
        if (getEndpoint().getComponent() == null || getListenerCalledByTheJmsClient(container) == null
                || !EndpointMessageListener.isProcessingOnCurrentThread(container.getMessageListener())) {
            return false;
        }
        try {
            CompletableFuture<Void> stop = CompletableFuture.runAsync(() -> {
                try {
                    if (detached != null) {
                        stopAndDestroyListenerContainer(detached);
                    } else {
                        container.stop();
                    }
                } catch (RuntimeException | Error e) {
                    // nobody waits for it
                    LOG.warn("Error stopping listener container on destination: {}. This exception will be ignored.",
                            getDestinationName(container), e);
                }
                if (detached != null) {
                    stopProcessorIfStopped();
                } else {
                    // a resume may have started the listener container before this stop: start it again
                    startIfResumed(container);
                }
            }, getEndpoint().getComponent().getStopListenerContainerExecutorService());
            if (detached != null) {
                detachedContainerStop = stop;
            }
            return true;
        } catch (RejectedExecutionException e) {
            // the component stopped meanwhile
            return false;
        }
    }

    /**
     * Stops the processor, unless the consumer was started again.
     */
    private void stopProcessorIfStopped() {
        lock.lock();
        try {
            if (isStopped()) {
                super.doStop();
            }
        } catch (Exception e) {
            LOG.warn("Error stopping the processor of the consumer of {}. This exception will be ignored.", getEndpoint(), e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Starts the listener container, unless the consumer is suspended again, or was stopped (which detached it). When
     * the consumer changes meanwhile, the listener container follows it. Nobody waits for it, so a failure is logged.
     * <p/>
     * The listener container is started and stopped without the containerLock: both wait for a stop that is in
     * progress, which waits for the messages in progress, and a route policy may need the lock to resume the consumer
     * for one of them.
     */
    private void startIfResumed(AbstractMessageListenerContainer container) {
        try {
            boolean started = false;
            while (true) {
                boolean detached;
                boolean resumed;
                containerLock.lock();
                try {
                    detached = listenerContainer != container;
                    resumed = !detached && initialized && isStartingOrStarted();
                } finally {
                    containerLock.unlock();
                }
                if (resumed == started) {
                    return;
                }
                if (resumed) {
                    startListenerContainer(container);
                } else {
                    container.stop();
                    if (detached) {
                        // the stop of the consumer may have destroyed it before this start
                        container.destroy();
                        return;
                    }
                }
                started = resumed;
            }
        } catch (RuntimeException | Error e) {
            LOG.warn("Error starting listener container on destination: {}. This exception will be ignored.",
                    getDestinationName(container), e);
        }
    }

    /**
     * Waits for the stop at most the time to wait for a thread pool to shut down, after the time a simple listener
     * container processes messages. Once the waiting thread is interrupted (such as by the graceful shutdown when its
     * timeout elapses), it waits at most {@link #MIN_STOP_WAIT} more: a listener container that is about to stop (the
     * broker answers) still stops in time, also for the consumers that the shutdown suspends after this one.
     *
     * @return null when the stop ended in time (when it failed, its exception is thrown), otherwise why this consumer
     *         gives up waiting
     */
    private String awaitStop(
            CompletableFuture<Void> stop, AbstractMessageListenerContainer container, DetachedListenerContainer detached) {
        long timeout = Math.max(MIN_STOP_WAIT,
                getEndpoint().getCamelContext().getExecutorServiceManager().getShutdownAwaitTermination());
        boolean interrupted = false;
        EndpointMessageListener listener = getListenerCalledByTheJmsClient(container);
        // the messages processed when the wait started, or when the previous wait elapsed: a message processed meanwhile
        // gives the full time once more, as the stop may only start once the last message is processed
        long processed = listener != null ? listener.getProcessed() : 0;
        try {
            while (true) {
                try {
                    stop.get(timeout, TimeUnit.MILLISECONDS);
                    return null;
                } catch (TimeoutException e) {
                    if (listener == null || !listener.isProcessing() && listener.getProcessed() == processed) {
                        return "did not end within " + timeout + " millis, as its listener container did not stop"
                               + NO_ANSWER;
                    }
                    if (detached != null && detached.stopped().get()) {
                        // the destroy waits for the messages: a route policy on another thread may call this for one of them
                        return STILL_PROCESSING;
                    }
                    processed = listener.getProcessed();
                    LOG.debug("Waiting for the listener container on destination {} to stop: it processes messages",
                            getDestinationName(container));
                }
            }
        } catch (ExecutionException e) {
            throw stopFailure(e.getCause());
        } catch (InterruptedException e) {
            interrupted = true;
            try {
                stop.get(MIN_STOP_WAIT, TimeUnit.MILLISECONDS);
                return null;
            } catch (ExecutionException failure) {
                throw stopFailure(failure.getCause());
            } catch (TimeoutException | InterruptedException again) {
                return "was interrupted before its listener container stopped" + NO_ANSWER;
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * The message listener of the listener container when the JMS client calls the route itself, and so stops the
     * connection only once the route returns: a simple listener container without a task executor (the default) or with
     * a synchronous one. With a thread pool of the application, the route runs on its threads, which the JMS client
     * does not wait for.
     */
    private EndpointMessageListener getListenerCalledByTheJmsClient(AbstractMessageListenerContainer container) {
        TaskExecutor taskExecutor = getEndpoint().getConfiguration().getTaskExecutor();
        if (container instanceof SimpleMessageListenerContainer
                && (taskExecutor == null || taskExecutor instanceof SyncTaskExecutor)
                && container.getMessageListener() instanceof EndpointMessageListener listener) {
            return listener;
        }
        return null;
    }

    /**
     * The stop that runs on a thread of the component. When this consumer gave up waiting for it, it logs its failure,
     * and for a suspend destroys the listener container once it stopped.
     */
    private void stopInBackground(
            AbstractMessageListenerContainer container, Runnable stop, AtomicBoolean waiting,
            CompletableFuture<DetachedListenerContainer> givenUp) {
        Throwable failure = null;
        try {
            stop.run();
        } catch (RuntimeException | Error e) {
            failure = e;
        }
        if (waiting.compareAndSet(true, false)) {
            // this consumer waits for the stop: it gets the failure unchanged, as from a stop on its own thread
            if (failure instanceof RuntimeException e) {
                throw e;
            } else if (failure instanceof Error e) {
                throw e;
            }
            return;
        }
        if (failure != null) {
            LOG.warn("Error stopping listener container on destination: {} in the background. This exception will be ignored.",
                    getDestinationName(container), failure);
        }
        // handed over by this consumer once it detached it
        DetachedListenerContainer suspended = givenUp.join();
        if (suspended != null) {
            try {
                destroyListenerContainer(suspended);
            } catch (RuntimeException | Error e) {
                LOG.warn("Error destroying listener container on destination: {} in the background. This exception will be"
                         + " ignored.",
                        getDestinationName(container), e);
            }
        }
    }

    private static void joinStop(CompletableFuture<Void> stop) {
        try {
            stop.join();
        } catch (CompletionException e) {
            throw stopFailure(e.getCause());
        }
    }

    private static RuntimeException stopFailure(Throwable cause) {
        if (cause instanceof Error error) {
            throw error;
        }
        return RuntimeCamelException.wrapRuntimeException(cause);
    }

    @Override
    protected void doStop() throws Exception {
        final DetachedListenerContainer detached = detachListenerContainer();
        if (detached != null) {
            if (getEndpoint().getConfiguration().isAsyncStopListener()) {
                getEndpoint().getAsyncStartStopExecutorService().submit(new Runnable() {
                    @Override
                    public void run() {
                        try {
                            stopAndDestroyListenerContainer(detached);
                        } catch (Exception e) {
                            LOG.warn("Error stopping listener container on destination: {}. This exception will be ignored.",
                                    getDestinationName(detached.container()), e);
                        }
                    }

                    @Override
                    public String toString() {
                        return "AsyncStopListenerTask[" + getDestinationName(detached.container()) + "]";
                    }
                });
            } else if (stopAfterMessageListener(detached.container(), detached)) {
                return;
            } else if (!stopWithinBound("stop", detached.container(), detached)) {
                return;
            }
        }
        CompletableFuture<Void> suspended = detachedContainerStop;
        if (suspended != null && !suspended.isDone()) {
            // the listener container of an earlier suspend still processes messages: the processor is stopped after them
            if (EndpointMessageListener.isProcessingOnCurrentThread(this)) {
                return;
            }
            awaitDetachedContainerStop(suspended);
        }

        super.doStop();
    }

    private void awaitDetachedContainerStop(CompletableFuture<Void> stop) {
        try {
            stop.get(Math.max(MIN_STOP_WAIT,
                    getEndpoint().getCamelContext().getExecutorServiceManager().getShutdownAwaitTermination()),
                    TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException e) {
            LOG.debug("The listener container of the suspended consumer of {} did not stop in time", getEndpoint(), e);
        }
    }

    @Override
    protected void doSuspend() throws Exception {
        AbstractMessageListenerContainer container = listenerContainer;
        if (container == null) {
            return;
        }
        DetachedListenerContainer detached = isClosedOnSuspend(container) ? detachSuspendedListenerContainer(container) : null;
        if (!stopAfterMessageListener(container, detached)) {
            stopWithinBound("suspend", container, detached);
        }
    }

    /**
     * Whether a suspend closes the JMS consumers of the listener container, and a resume creates a new one. The stop of
     * a listener container only stops its JMS connection. A pooled connection ignores that, and a shared one continues
     * for its other users, so a simple listener container without a thread pool would process the messages that follow.
     * <p/>
     * It is kept for a topic, as a subscription that is not durable would miss the messages sent meanwhile, and with a
     * client id, which the new connection could not use until this one is closed.
     */
    private boolean isClosedOnSuspend(AbstractMessageListenerContainer container) {
        return getListenerCalledByTheJmsClient(container) != null && !container.isPubSubDomain()
                && container.getClientId() == null;
    }

    @Override
    protected void doResume() throws Exception {
        final AbstractMessageListenerContainer container;
        final boolean wasInitialized;
        final boolean startAgain;
        final boolean start;
        containerLock.lock();
        try {
            container = listenerContainer;
            wasInitialized = initialized;
            if (!wasInitialized && asyncStartPending) {
                // the asynchronous start task has not checked the status yet: it starts the container, as the
                // consumer is no longer suspended
                LOG.debug("Resuming consumer on destination {} while the asynchronous start of its listener container"
                          + " is pending",
                        getDestinationName(container));
                return;
            }
            // the listener container was started and counted before, but its start failed (for example
            // testConnectionOnStartup with asyncStartListener=true)
            startAgain = !wasInitialized && listenerContainerCounted;
            start = startOnResume;
        } finally {
            containerLock.unlock();
        }

        if (startAgain) {
            // start the same listener container again: it is already counted as running on the endpoint
            LOG.info("Starting listener container on destination {} again, as its earlier start did not complete",
                    getDestinationName(container));
            prepareAndStartListenerContainer(container, getEndpoint().getConfiguration().isAsyncStartListener(), start);
        } else if (!wasInitialized && start) {
            // a suspend that did not end in time took the listener container away from this consumer: create a new one
            // (unless created meanwhile), and start it as the resume starts the listener container that a suspend that
            // ends in time keeps (also without auto startup)
            createAndStartListenerContainer(true);
        } else if (!wasInitialized) {
            // we may not have been started before, and now the end user calls resume, so lets handle that and start it first
            doStart();
        } else if (container != null) {
            // also when an asynchronous start task is still starting the container: a suspend meanwhile may have
            // stopped it after the task's start()
            if (EndpointMessageListener.isProcessingOnCurrentThread(container.getMessageListener())
                    && getListenerCalledByTheJmsClient(container) != null && getEndpoint().getComponent() != null) {
                // a suspend by the same message listener may not have ended, as it waits for this thread: do not wait for it
                try {
                    getEndpoint().getComponent().getStopListenerContainerExecutorService()
                            .execute(() -> startIfResumed(container));
                } catch (RejectedExecutionException e) {
                    // the component stopped meanwhile
                    startListenerContainer(container);
                }
            } else {
                startListenerContainer(container);
            }
        } else {
            LOG.warn("The listener container of the consumer of {} is not instantiated: restart the route", getEndpoint());
        }
    }

    private static String getDestinationName(AbstractMessageListenerContainer container) {
        if (container == null) {
            return null;
        } else if (container.getDestination() != null) {
            return container.getDestination().toString();
        } else {
            return container.getDestinationName();
        }
    }

    /**
     * Set the JMS message selector expression (or {@code null} if none). Default is none.
     * <p>
     * See the JMS specification for a detailed definition of selector expressions.
     * <p>
     * Note: The message selector may be replaced at runtime, with the listener container picking up the new selector
     * value immediately (works e.g. with DefaultMessageListenerContainer, as long as the cache level is less than
     * CACHE_CONSUMER). However, this is considered advanced usage; use it with care!
     */
    @ManagedAttribute(description = "Changes the JMS selector, as long the cache level is less than CACHE_CONSUMER.")
    public String getMessageSelector() {
        if (listenerContainer != null) {
            return listenerContainer.getMessageSelector();
        } else {
            return null;
        }
    }

    @ManagedAttribute(description = "Changes the JMS selector, as long the cache level is less than CACHE_CONSUMER.")
    public void setMessageSelector(String messageSelector) {
        if (listenerContainer != null) {
            listenerContainer.setMessageSelector(messageSelector);
        }
    }

    /**
     * A listener container detached from this consumer by a stop, or by a suspend that did not end in time, with the
     * private thread pool it uses (if any).
     *
     * @param counted      whether the start of this consumer counted it as running on the endpoint (not one that
     *                     {@link #getListenerContainer()} created while the consumer had none)
     * @param poolReleased whether its private thread pool was handed back to the ExecutorServiceManager
     * @param stopped      whether its stop returned, so only its destroy is left
     */
    private record DetachedListenerContainer(AbstractMessageListenerContainer container, ExecutorService executorService,
            boolean shutdownExecutorService, boolean counted, AtomicBoolean poolReleased, AtomicBoolean stopped) {
    }

}
