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
package org.apache.activemq.util.osgi;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.IOException;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.activemq.broker.BrokerFactory;
import org.apache.activemq.broker.BrokerFactoryHandler;
import org.apache.activemq.broker.DefaultBrokerFactory;
import org.apache.activemq.broker.region.group.GroupFactoryFinder;
import org.apache.activemq.broker.region.group.MessageGroupMapFactory;
import org.apache.activemq.broker.region.group.SimpleMessageGroupMapFactory;
import org.apache.activemq.util.FactoryFinder;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.osgi.framework.Bundle;
import org.osgi.framework.BundleContext;
import org.osgi.framework.wiring.BundleWiring;

public class ActivatorTest {

    private static final String BROKER_FACTORY_PATH = "META-INF/services/org/apache/activemq/broker/";
    private static final String GROUP_FACTORY_PATH = "META-INF/services/org/apache/activemq/groups/";

    private static final String SEPARATORS_MESSAGE = "Provided key may not contain path separators";
    private static final String ESCAPES_MESSAGE = "Provided key escapes the FactoryFinder configured directory";

    private final List<String> resourceLookups = new CopyOnWriteArrayList<String>();
    private FactoryFinder.ObjectFactory originalObjectFactory;
    private BundleContext bundleContext;
    private Activator activator;

    @Before
    public void setUp() throws Exception {
        originalObjectFactory = FactoryFinder.getObjectFactory();

        final Bundle bundle = newBundle();
        bundleContext = proxy(BundleContext.class, new Handler() {
            @Override
            public Object invoke(Method method, Object[] args) {
                if ("getBundle".equals(method.getName())) {
                    return bundle;
                } else if ("getBundles".equals(method.getName())) {
                    return new Bundle[] {bundle};
                }
                return null;
            }
        });

        activator = new Activator();
        activator.start(bundleContext);
    }

    @After
    public void tearDown() throws Exception {
        try {
            activator.stop(bundleContext);
        } finally {
            FactoryFinder.setObjectFactory(originalObjectFactory);
        }
    }

    @Test
    public void testCreateFromConfiguredDirectory() throws Exception {
        Object created = activator.create(GROUP_FACTORY_PATH + "simple");
        assertTrue(created instanceof SimpleMessageGroupMapFactory);

        MessageGroupMapFactory typed = activator.create(GROUP_FACTORY_PATH + "simple", MessageGroupMapFactory.class);
        assertTrue(typed instanceof SimpleMessageGroupMapFactory);
    }

    // The broker factory finders use the activator once it replaced the default ObjectFactory
    @Test
    public void testFactoryFindersUseActivator() throws Exception {
        assertSame(activator, FactoryFinder.getObjectFactory());

        assertTrue(GroupFactoryFinder.createMessageGroupMapFactory("simple") instanceof SimpleMessageGroupMapFactory);
        assertTrue(BrokerFactory.createBrokerFactoryHandler("broker") instanceof DefaultBrokerFactory);
        assertEquals(2, resourceLookups.size());

        try {
            GroupFactoryFinder.createMessageGroupMapFactory("../broker/broker");
            fail("should have failed instantiation");
        } catch (IOException e) {
            assertTrue("unexpected cause: " + e.getCause(), e.getCause() instanceof InstantiationException);
            assertEquals(SEPARATORS_MESSAGE, e.getCause().getMessage());
        }
        // the service lookup must not have been attempted for the escaping key
        assertEquals(2, resourceLookups.size());
    }

    // Test the class is validated against the required type before it is instantiated
    @Test
    public void testInterfaceMismatch() throws Exception {
        try {
            Object created = activator.create(GROUP_FACTORY_PATH + "simple", BrokerFactoryHandler.class);
            fail("should have failed instantiation, created " + created);
        } catch (InstantiationException e) {
            assertTrue(e.getMessage(), e.getMessage().contains(SimpleMessageGroupMapFactory.class.getName()
                    + " is not assignable to interface " + BrokerFactoryHandler.class.getName()));
        }
    }

    // Validate again for previously cached classes in case a path is re-used with a different requiredType
    @Test
    public void testInterfaceMismatchCached() throws Exception {
        assertTrue(activator.create(GROUP_FACTORY_PATH + "simple", MessageGroupMapFactory.class)
                instanceof SimpleMessageGroupMapFactory);
        try {
            Object created = activator.create(GROUP_FACTORY_PATH + "simple", BrokerFactoryHandler.class);
            fail("should have failed instantiation, created " + created);
        } catch (InstantiationException e) {
            assertTrue(e.getMessage(), e.getMessage().contains(SimpleMessageGroupMapFactory.class.getName()
                    + " is not assignable to interface " + BrokerFactoryHandler.class.getName()));
        }
        assertEquals(1, resourceLookups.size());
    }

    // Test path traversal attempts will throw an error
    @Test
    public void testPathTraversal() throws Exception {
        assertRejected(BROKER_FACTORY_PATH + "../groups/simple", ESCAPES_MESSAGE);
    }

    @Test
    public void testPathTraversal2() throws Exception {
        assertRejected(BROKER_FACTORY_PATH + "..", ESCAPES_MESSAGE);
    }

    @Test
    public void testPathTraversal3() throws Exception {
        // test backslashes as well
        assertRejected(BROKER_FACTORY_PATH + "..\\groups\\simple", SEPARATORS_MESSAGE);
    }

    private void assertRejected(String path, String message) throws Exception {
        try {
            Object created = activator.create(path);
            fail("should have failed instantiation, created " + created);
        } catch (InstantiationException e) {
            assertEquals(message, e.getMessage());
        }
        try {
            Object created = activator.create(path, Object.class);
            fail("should have failed instantiation, created " + created);
        } catch (InstantiationException e) {
            assertEquals(message, e.getMessage());
        }
        // the service lookup must not have been attempted for the escaping path
        assertEquals(Collections.emptyList(), resourceLookups);
    }

    /**
     * Creates a bundle that serves resources and classes from the test class path and,
     * like an exploded bundle on the file system, resolves relative path sections.
     */
    private Bundle newBundle() {
        final ClassLoader loader = ActivatorTest.class.getClassLoader();
        final BundleWiring wiring = proxy(BundleWiring.class, new Handler() {
            @Override
            public Object invoke(Method method, Object[] args) {
                return Collections.emptyList();
            }
        });
        return proxy(Bundle.class, new Handler() {
            @Override
            public Object invoke(Method method, Object[] args) throws Exception {
                String name = method.getName();
                if ("getBundleId".equals(name)) {
                    return 1L;
                } else if ("getState".equals(name)) {
                    return Bundle.ACTIVE;
                } else if ("adapt".equals(name)) {
                    return wiring;
                } else if ("getResource".equals(name)) {
                    String path = (String) args[0];
                    resourceLookups.add(path);
                    return loader.getResource(URI.create(path.replace('\\', '/')).normalize().getPath());
                } else if ("loadClass".equals(name)) {
                    return loader.loadClass((String) args[0]);
                }
                return null;
            }
        });
    }

    private interface Handler {
        Object invoke(Method method, Object[] args) throws Exception;
    }

    private static <T> T proxy(final Class<T> type, final Handler handler) {
        return type.cast(Proxy.newProxyInstance(ActivatorTest.class.getClassLoader(), new Class<?>[] {type},
                new InvocationHandler() {
                    @Override
                    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
                        if ("toString".equals(method.getName()) && method.getParameterTypes().length == 0) {
                            return type.getSimpleName();
                        } else if ("hashCode".equals(method.getName()) && method.getParameterTypes().length == 0) {
                            return System.identityHashCode(proxy);
                        } else if ("equals".equals(method.getName()) && method.getParameterTypes().length == 1) {
                            return proxy == args[0];
                        }
                        return handler.invoke(method, args);
                    }
                }));
    }
}
