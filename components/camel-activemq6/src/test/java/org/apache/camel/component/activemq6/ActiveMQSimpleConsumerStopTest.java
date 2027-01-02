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
package org.apache.camel.component.activemq6;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.activemq.broker.BrokerService;
import org.apache.camel.CamelContext;
import org.apache.camel.Consumer;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.impl.DefaultCamelContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The stop of a consumer with consumerType=Simple closes the JMS consumer once the message in progress is acknowledged
 * or committed. The ActiveMQ client forgets the message otherwise, and the broker delivers it again.
 */
public class ActiveMQSimpleConsumerStopTest {

    private BrokerService broker;
    private CamelContext context;

    @BeforeEach
    void startBroker() throws Exception {
        broker = new BrokerService();
        broker.setPersistent(false);
        broker.setUseJmx(false);
        broker.setAdvisorySupport(false);
        String url = broker.addConnector("tcp://localhost:0").getPublishableConnectString();
        broker.start();
        broker.waitUntilStarted();

        ActiveMQComponent component = new ActiveMQComponent();
        component.setBrokerURL(url);
        context = new DefaultCamelContext();
        context.addComponent("activemq", component);
        context.start();
    }

    @AfterEach
    void stopBroker() throws Exception {
        context.stop();
        broker.stop();
    }

    @ParameterizedTest
    @ValueSource(strings = { "&transacted=true", "&acknowledgementModeName=CLIENT_ACKNOWLEDGE" })
    void stopWaitsForTheMessageInProgress(String options) throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        List<String> received = new CopyOnWriteArrayList<>();
        context.addRoutes(new RouteBuilder() {
            @Override
            public void configure() {
                from("activemq:queue:stop?consumerType=Simple" + options).routeId("stop").process(e -> {
                    received.add(e.getMessage().getBody(String.class));
                    started.countDown();
                    assertTrue(release.await(20, TimeUnit.SECONDS));
                });
            }
        });
        List<String> sent = List.of("A", "B", "C");
        sent.forEach(body -> context.createProducerTemplate().sendBody("activemq:queue:stop", body));
        assertTrue(started.await(20, TimeUnit.SECONDS));

        Consumer consumer = context.getRoute("stop").getConsumer();
        CompletableFuture<Void> stop = CompletableFuture.runAsync(consumer::stop);
        try {
            assertThrows(TimeoutException.class, () -> stop.get(500, TimeUnit.MILLISECONDS),
                    "The stop did not wait for the message in progress");
        } finally {
            release.countDown();
        }
        stop.get(20, TimeUnit.SECONDS);
        consumer.start();

        // the broker delivers a message again before the ones after it
        await().atMost(20, TimeUnit.SECONDS).until(() -> received.contains("C"));
        assertEquals(1, Collections.frequency(received, "A"), () -> "Received: " + received);
        assertEquals(sent, received);
    }
}
