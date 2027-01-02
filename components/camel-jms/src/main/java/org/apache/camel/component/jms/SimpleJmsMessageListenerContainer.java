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

    // the time for a message that the JMS client already delivers to arrive here, before its JMS consumer is closed
    private static final long ARRIVAL_MILLIS = 100;

    private final JmsEndpoint endpoint;
    private final Lock processingLock = new ReentrantLock();
    private final Condition processed = processingLock.newCondition();
    private final ThreadLocal<Boolean> processingThread = new ThreadLocal<>();
    // held to close a JMS consumer, or to roll back a message that arrives meanwhile
    private final Lock closingLock = new ReentrantLock();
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
            processing++;
            if (closing) {
                return false;
            }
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
            JmsUtils.closeMessageConsumer(jmsConsumers.remove(session));
        } finally {
            messageDone();
        }
    }

    private void messageDone() {
        processingLock.lock();
        try {
            processing--;
            processed.signalAll();
        } finally {
            processingLock.unlock();
        }
    }

    /**
     * Leaves a message that arrives while the JMS consumers are closed to the broker, which delivers it again as it is
     * rolled back, or recovered with CLIENT_ACKNOWLEDGE. A pooled session is not closed, so the message would otherwise
     * stay in progress there.
     */
    private void leaveMessage(Session session) {
        boolean locked = false;
        try {
            // the ActiveMQ client defers the close to the end of the transaction, and would never close the JMS consumer
            // when the transaction ends just before. Other clients wait for this thread in the close, so do not wait long
            locked = closingLock.tryLock(1, TimeUnit.SECONDS);
            rollbackIfNecessary(session);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (JMSException e) {
            logger.debug("Error rolling back a message while the container shuts down. This exception will be ignored.", e);
        } finally {
            try {
                JmsUtils.closeMessageConsumer(jmsConsumers.get(session));
            } finally {
                if (locked) {
                    closingLock.unlock();
                }
                messageDone();
            }
        }
    }

    /**
     * Closes the JMS consumers and sessions once the messages in progress are acknowledged or committed. A JMS client
     * can forget these messages when another thread closes the consumer (ActiveMQ does), and the broker then delivers
     * them again.
     * <p/>
     * This waits as long as the messages take, or until the waiting thread is interrupted. {@link JmsConsumer} calls it
     * on a thread of the component, and gives up waiting for it earlier.
     */
    @Override
    protected void doShutdown() throws JMSException {
        if (processingThread.get() == null && isAcknowledgedByContainer()) {
            awaitProcessed();
            closeConsumers();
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
        processingLock.lock();
        try {
            shuttingDown = true;
            // leave a busy JMS consumer to the thread of its next message, which closes it. The ActiveMQ client starts a
            // transaction before the message arrives here, and a rollback by the close of the JMS session at that time can
            // keep it from closing the JMS consumer, which then holds the messages that follow
            long nanos = TimeUnit.MILLISECONDS.toNanos(ARRIVAL_MILLIS);
            while (processing > 0 || nanos > 0 && !jmsConsumers.isEmpty()) {
                if (processing > 0) {
                    processed.await();
                } else {
                    nanos = processed.awaitNanos(nanos);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            closing = true;
            processingLock.unlock();
        }
    }

    /**
     * Closes the JMS consumers, and waits for the messages that arrived meanwhile and are left to the broker, before
     * the JMS sessions are closed.
     */
    private void closeConsumers() {
        closingLock.lock();
        try {
            jmsConsumers.values().forEach(JmsUtils::closeMessageConsumer);
        } finally {
            closingLock.unlock();
        }
        processingLock.lock();
        try {
            while (processing > 0) {
                processed.await();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            processingLock.unlock();
        }
    }
}
