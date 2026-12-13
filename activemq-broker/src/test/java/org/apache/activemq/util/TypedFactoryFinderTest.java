/**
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
package org.apache.activemq.util;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.net.URI;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import javax.net.ServerSocketFactory;

import org.apache.activemq.broker.BrokerFactory;
import org.apache.activemq.broker.BrokerFactoryHandler;
import org.apache.activemq.broker.DefaultBrokerFactory;
import org.apache.activemq.broker.region.group.GroupFactoryFinder;
import org.apache.activemq.broker.region.group.MessageGroupMapFactory;
import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.TransportFactory;
import org.apache.activemq.transport.auto.AutoTcpTransportServer;
import org.apache.activemq.transport.tcp.SslTransportFactory;
import org.apache.activemq.transport.tcp.TcpTransportFactory;
import org.apache.activemq.util.FactoryFinder.ObjectFactory;
import org.apache.activemq.wireformat.WireFormatFactory;
import org.junit.Test;

public class TypedFactoryFinderTest {

    private static final String TRANSPORT_FACTORY_PATH = "META-INF/services/org/apache/activemq/transport/";
    private static final String WIREFORMAT_FACTORY_PATH = "META-INF/services/org/apache/activemq/wireformat/";
    private static final String BROKER_FACTORY_PATH = "META-INF/services/org/apache/activemq/broker/";
    private static final String GROUP_FACTORY_PATH = "META-INF/services/org/apache/activemq/groups/";
    private static final String TEST_FACTORY_PATH = "META-INF/services/org/apache/activemq/test/typedfactoryfinder/";

    private static final String SEPARATORS_MESSAGE = "Provided key may not contain path separators";
    private static final String ESCAPES_MESSAGE = "Provided key escapes the FactoryFinder configured directory";

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("../../tcp");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals(SEPARATORS_MESSAGE, e.getMessage());
        }
    }

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal2() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        try {
            finder.newInstance("..");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals(ESCAPES_MESSAGE, e.getMessage());
        }
    }

    @Test
    public void testPathTraversal3() throws Exception {
        TypedFactoryFinder<TransportFactory> finder
                = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH, TransportFactory.class);

        // test backslashes as well
        try {
            finder.newInstance("..\\..\\tcp");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertEquals(SEPARATORS_MESSAGE, e.getMessage());
        }
    }

    @Test(expected = IOException.class)
    public void testLoadClassNull() throws IOException, ClassNotFoundException {
        TypedFactoryFinder.loadClass(null);
    }

    @Test(expected = ClassNotFoundException.class)
    public void testLoadClassNotFound() throws IOException, ClassNotFoundException {
        TypedFactoryFinder.loadClass("some.invalid.ClassName");
    }

    // Verify interface check works to verify that
    // any classes loaded will implement/extend the required type
    @Test
    public void testInterfaceMismatch() throws Exception {
        // use wrong interface type, WIREFORMAT_FACTORY_PATH should be of type WireFormatFactory
        // and not TransportFactory
        TypedFactoryFinder<TransportFactory> factory = new TypedFactoryFinder<>(WIREFORMAT_FACTORY_PATH,
                TransportFactory.class);
        // This is a valid impl in the wireformat directory, but it isn't a TransportFactory type
        try {
            factory.newInstance("default");
            fail("should have failed instantiation");
        } catch (InstantiationException e) {
            assertTrue(e.getMessage().contains("OpenWireFormatFactory is not assignable to class " +
                    TransportFactory.class.getName()));
        }
    }

    // The class registered for a key is validated before an instance of it is created
    @Test
    public void testInterfaceMismatchNotInstantiated() throws Exception {
        TypedFactoryFinder<MessageGroupMapFactory> finder = new TypedFactoryFinder<>(TEST_FACTORY_PATH,
                MessageGroupMapFactory.class);
        assertTrue(finder.newInstance("valid") instanceof TestMessageGroupMapFactory);

        for (int i = 0; i < 2; i++) {
            try {
                finder.newInstance("invalid");
                fail("should have failed instantiation");
            } catch (InstantiationException e) {
                assertTrue(e.getMessage(), e.getMessage().contains(NotAMessageGroupMapFactory.class.getName()
                        + " is not assignable to interface " + MessageGroupMapFactory.class.getName()));
            }
        }
        assertEquals(0, NotAMessageGroupMapFactory.INSTANCES.get());
    }

    @Test
    public void testFindAll() throws Exception {
        TypedFactoryFinder<TransportFactory> finder = new TypedFactoryFinder<>(TRANSPORT_FACTORY_PATH,
                TransportFactory.class);
        assertEquals(TransportFactory.class, finder.getRequiredType());
        assertTrue(finder.newInstance("tcp") instanceof TcpTransportFactory);
        assertTrue(finder.newInstance("ssl") instanceof SslTransportFactory);
        assertEquals(TRANSPORT_FACTORY_PATH + "tcp", finder.resolvePath("tcp"));
        // should not contain backslashes, even on Windows
        assertFalse(finder.resolvePath("tcp").contains("\\"));

        try {
            // abc is allowed but we should not be able to find it
            finder.newInstance("abc");
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertTrue(e.getMessage().contains("Could not find factory class for resource"));
        }
    }

    @Test
    public void testBackslashReplace() throws Exception {
        // Forward slashes are usually used but this test uses backslashes to
        // test that resolvePath() will replace any backslashes
        String backslashPath = BROKER_FACTORY_PATH.replace("/", "\\");
        TypedFactoryFinder<BrokerFactoryHandler> finder = new TypedFactoryFinder<>(backslashPath,
                BrokerFactoryHandler.class);
        assertNotNull(finder.newInstance("broker"));
        // should not contain backslashes
        assertFalse(finder.resolvePath("broker").contains("\\"));
    }

    @Test
    public void testBrokerFactoryPathTraversal() throws Exception {
        // a broker factory handler from the expected directory still loads
        BrokerFactoryHandler handler = BrokerFactory.createBrokerFactoryHandler("broker");
        assertTrue(handler instanceof DefaultBrokerFactory);

        // escape the broker directory and resolve back into it
        assertCause(brokerFactoryFailure("../broker/broker"), SEPARATORS_MESSAGE);
        // escape the broker directory to instantiate a message group factory
        assertCause(brokerFactoryFailure("../groups/simple"), SEPARATORS_MESSAGE);
        assertCause(brokerFactoryFailure("..\\groups\\simple"), SEPARATORS_MESSAGE);
        assertCause(brokerFactoryFailure(".."), ESCAPES_MESSAGE);
    }

    @Test
    public void testGroupFactoryFinderPathTraversal() throws Exception {
        // message group factories from the expected directory still load
        MessageGroupMapFactory factory = GroupFactoryFinder.createMessageGroupMapFactory("simple");
        assertTrue(factory instanceof SimpleMessageGroupMapFactory);
        assertNotNull(GroupFactoryFinder.createMessageGroupMapFactory("cached?cacheSize=10"));

        // escape the groups directory and resolve back into it
        assertCause(groupFactoryFailure("../groups/simple"), SEPARATORS_MESSAGE);
        assertCause(groupFactoryFailure("../groups/simple?cacheSize=10"), SEPARATORS_MESSAGE);
        // escape the groups directory to instantiate a broker factory
        assertCause(groupFactoryFailure("../broker/broker"), SEPARATORS_MESSAGE);
        assertCause(groupFactoryFailure("..\\broker\\broker"), SEPARATORS_MESSAGE);
        assertCause(groupFactoryFailure(".."), ESCAPES_MESSAGE);
    }

    @Test
    public void testAutoTransportPathTraversal() throws Exception {
        AutoTcpTransportServer server = new AutoTcpTransportServer(new TcpTransportFactory(),
                new URI("auto://localhost:0"), ServerSocketFactory.getDefault(), null, null);

        // wire formats and transports from the expected directories still load
        WireFormatFactory wireFormatFactory = server.findWireFormatFactory("default", null);
        assertTrue(wireFormatFactory instanceof OpenWireFormatFactory);
        TransportFactory transportFactory = server.findTransportFactory("tcp", null);
        assertTrue(transportFactory instanceof TcpTransportFactory);

        // escape the wireformat directory to instantiate a transport factory
        try {
            server.findWireFormatFactory("../transport/tcp", null);
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertCause(e, SEPARATORS_MESSAGE);
        }
        try {
            server.findWireFormatFactory("..", null);
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertCause(e, ESCAPES_MESSAGE);
        }

        // escape the transport directory to instantiate a wire format factory
        try {
            server.findTransportFactory("../wireformat/default", null);
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertCause(e, SEPARATORS_MESSAGE);
        }
        try {
            server.findTransportFactory("..\\wireformat\\default", null);
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertCause(e, SEPARATORS_MESSAGE);
        }
        try {
            server.findTransportFactory("..", null);
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertCause(e, ESCAPES_MESSAGE);
        }
    }

    // A custom ObjectFactory can only create instances, so the created instance is validated
    @Test
    public void testCustomObjectFactory() throws Exception {
        final List<String> paths = new CopyOnWriteArrayList<>();
        ObjectFactory original = FactoryFinder.getObjectFactory();
        FactoryFinder.setObjectFactory(new ObjectFactory() {
            @Override
            public Object create(String path) {
                paths.add(path);
                return new Object();
            }
        });
        try {
            TypedFactoryFinder<MessageGroupMapFactory> finder = new TypedFactoryFinder<>(GROUP_FACTORY_PATH,
                    MessageGroupMapFactory.class);
            try {
                finder.newInstance("simple");
                fail("should have failed instantiation");
            } catch (InstantiationException e) {
                assertTrue(e.getMessage(), e.getMessage().contains("is not assignable to interface "
                        + MessageGroupMapFactory.class.getName()));
            }
            try {
                finder.newInstance("../broker/broker");
                fail("should have failed instantiation");
            } catch (InstantiationException e) {
                assertEquals(SEPARATORS_MESSAGE, e.getMessage());
            }
            // the escaping key never reached the object factory
            assertEquals(Collections.singletonList(GROUP_FACTORY_PATH + "simple"), paths);
        } finally {
            FactoryFinder.setObjectFactory(original);
        }
    }

    // A TypedObjectFactory is handed the required type so it can validate the class before creating it
    @Test
    public void testTypedObjectFactory() throws Exception {
        final List<String> paths = new CopyOnWriteArrayList<>();
        final List<Class<?>> requiredTypes = new CopyOnWriteArrayList<>();
        ObjectFactory original = FactoryFinder.getObjectFactory();
        FactoryFinder.setObjectFactory(new TypedFactoryFinder.TypedObjectFactory() {
            @Override
            public Object create(String path) {
                throw new UnsupportedOperationException("Create is not supported without requiredType");
            }

            @Override
            public <T> T create(String path, Class<T> requiredType) {
                paths.add(path);
                requiredTypes.add(requiredType);
                return requiredType.cast(new SimpleMessageGroupMapFactory());
            }
        });
        try {
            TypedFactoryFinder<MessageGroupMapFactory> finder = new TypedFactoryFinder<>(GROUP_FACTORY_PATH,
                    MessageGroupMapFactory.class);
            assertTrue(finder.newInstance("simple") instanceof SimpleMessageGroupMapFactory);
            try {
                finder.newInstance("..");
                fail("should have failed instantiation");
            } catch (InstantiationException e) {
                assertEquals(ESCAPES_MESSAGE, e.getMessage());
            }
            assertEquals(Collections.singletonList(GROUP_FACTORY_PATH + "simple"), paths);
            assertEquals(Collections.<Class<?>>singletonList(MessageGroupMapFactory.class), requiredTypes);
        } finally {
            FactoryFinder.setObjectFactory(original);
        }
    }

    private static IOException brokerFactoryFailure(String type) {
        try {
            BrokerFactoryHandler handler = BrokerFactory.createBrokerFactoryHandler(type);
            throw new AssertionError("should have failed instantiation of " + type + ", created " + handler);
        } catch (IOException e) {
            return e;
        }
    }

    private static IOException groupFactoryFailure(String type) {
        try {
            MessageGroupMapFactory factory = GroupFactoryFinder.createMessageGroupMapFactory(type);
            throw new AssertionError("should have failed instantiation of " + type + ", created " + factory);
        } catch (IOException e) {
            return e;
        }
    }

    private static void assertCause(IOException e, String message) {
        Throwable cause = e.getCause();
        assertTrue("unexpected cause: " + cause, cause instanceof InstantiationException);
        assertEquals(message, cause.getMessage());
    }

    public static class TestMessageGroupMapFactory extends SimpleMessageGroupMapFactory {
    }

    public static class NotAMessageGroupMapFactory {
        static final AtomicInteger INSTANCES = new AtomicInteger();

        public NotAMessageGroupMapFactory() {
            INSTANCES.incrementAndGet();
        }
    }
}
