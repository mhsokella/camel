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

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import jakarta.jms.JMSException;
import jakarta.jms.Message;
import jakarta.jms.MessageConsumer;
import jakarta.jms.Session;

import org.springframework.core.task.SyncTaskExecutor;
import org.springframework.core.task.TaskExecutor;
import org.springframework.jms.listener.SimpleMessageListenerContainer;
import org.springframework.jms.support.JmsUtils;

/**
 * The simple {@link org.springframework.jms.listener.SimpleMessageListenerContainer container} which listen for
 * messages on the JMS destination.
 * <p/>
 * This implementation extends Springs {@link org.springframework.jms.listener.SimpleMessageListenerContainer}.
 */
public class SimpleJmsMessageListenerContainer extends SimpleMessageListenerContainer {

    private final JmsEndpoint endpoint;
    private final Lock processingLock = new ReentrantLock();
    private final Condition processed = processingLock.newCondition();
    private final ThreadLocal<Boolean> processingThread = new ThreadLocal<>();
    private final Map<Session, MessageConsumer> jmsConsumers = new ConcurrentHashMap<>();
    // guarded by the processingLock: the messages in progress, and whether the container waits for them to shut down, and
    // closes the JMS consumers after that
    private int processing;
    private boolean shuttingDown;
    private boolean closing;

    public SimpleJmsMessageListenerContainer(JmsEndpoint endpoint) {
        this.endpoint = endpoint;
    }

    @Override
    protected boolean runningAllowed() {
        // do not run if we have been stopped
        return endpoint.isRunning();
    }

    @Override
    protected void initializeConsumers() throws JMSException {
        processingLock.lock();
        try {
            shuttingDown = false;
            closing = false;
        } finally {
            processingLock.unlock();
        }
        super.initializeConsumers();
    }

    @Override
    protected MessageConsumer createListenerConsumer(Session session) throws JMSException {
        MessageConsumer answer = super.createListenerConsumer(session);
        jmsConsumers.put(session, answer);
        return answer;
    }

    @Override
    public void onException(JMSException exception) {
        // the connection is lost: the container creates new JMS sessions and consumers
        jmsConsumers.clear();
        super.onException(exception);
    }

    @Override
    protected void processMessage(Message message, Session session) {
        if (!beginMessage()) {
            leaveMessage(session);
            return;
        }
        try {
            super.processMessage(message, session);
        } finally {
            endMessage(session);
        }
    }

    private boolean beginMessage() {
        processingLock.lock();
        try {
            if (closing) {
                return false;
            }
            processing++;
        } finally {
            processingLock.unlock();
        }
        processingThread.set(true);
        return true;
    }

    /**
     * Once the container shuts down, this thread closes the JMS consumer that called it, which a message listener may
     * do, so that no message follows.
     */
    private void endMessage(Session session) {
        processingThread.remove();
        processingLock.lock();
        try {
            if (!shuttingDown) {
                processing--;
                return;
            }
        } finally {
            processingLock.unlock();
        }
        try {
            JmsUtils.closeMessageConsumer(jmsConsumers.get(session));
        } finally {
            processingLock.lock();
            try {
                processing--;
                processed.signalAll();
            } finally {
                processingLock.unlock();
            }
        }
    }

    /**
     * Leaves a message that arrives while the JMS consumers are closed to the broker, which delivers it again as it is
     * not acknowledged or committed.
     */
    private void leaveMessage(Session session) {
        try {
            if (session.getTransacted()) {
                // a JMS client can defer the close to the end of the transaction
                rollbackIfNecessary(session);
            }
        } catch (JMSException e) {
            logger.debug("Error rolling back a message while the container shuts down. This exception will be ignored.", e);
        }
        JmsUtils.closeMessageConsumer(jmsConsumers.get(session));
    }

    /**
     * Closes the JMS consumers and sessions once the messages in progress are acknowledged or committed. A JMS client
     * can forget these messages when another thread closes the consumer (ActiveMQ does), and the broker then delivers
     * them again.
     */
    @Override
    protected void doShutdown() throws JMSException {
        if (processingThread.get() == null && isAcknowledgedByContainer()) {
            awaitProcessed();
        }
        try {
            super.doShutdown();
        } finally {
            jmsConsumers.clear();
        }
    }

    /**
     * Whether this container acknowledges or commits a message on the thread of the JMS client that delivers it. In the
     * other modes, the JMS client acknowledges it after that, and with a thread pool of the application, another thread
     * does.
     */
    private boolean isAcknowledgedByContainer() {
        TaskExecutor taskExecutor = endpoint.getConfiguration().getTaskExecutor();
        return getMessageListener() instanceof EndpointMessageListener
                && (isSessionTransacted() || getSessionAcknowledgeMode() == Session.CLIENT_ACKNOWLEDGE)
                && (taskExecutor == null || taskExecutor instanceof SyncTaskExecutor);
    }

    private void awaitProcessed() {
        long nanos = TimeUnit.MILLISECONDS
                .toNanos(endpoint.getCamelContext().getExecutorServiceManager().getShutdownAwaitTermination());
        processingLock.lock();
        try {
            shuttingDown = true;
            while (processing > 0 && nanos > 0) {
                nanos = processed.awaitNanos(nanos);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            closing = true;
            processingLock.unlock();
        }
    }
}
