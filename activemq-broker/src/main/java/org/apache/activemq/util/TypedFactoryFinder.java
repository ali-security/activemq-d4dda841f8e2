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

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.apache.activemq.util.FactoryFinder.ObjectFactory;

/**
 * Finds and instantiates the implementations of a required type that are
 * registered in a service directory, the same way {@link FactoryFinder} does,
 * while making sure that:
 * <ul>
 * <li>the key may not escape the configured service directory, and</li>
 * <li>the loaded class is assignable to the required type.</li>
 * </ul>
 *
 * The configured {@link FactoryFinder#getObjectFactory() ObjectFactory} is
 * honoured: a {@link TypedObjectFactory} validates the class before creating
 * an instance of it, the default standalone strategy is applied here with the
 * class validated before it is instantiated, and the instance created by any
 * other custom ObjectFactory is validated before it is returned.
 *
 * @param <T> the required type of the created instances
 */
public class TypedFactoryFinder<T> {

    /**
     * An {@link ObjectFactory} that validates the class found for a service
     * path against a required type before creating an instance of it.
     */
    public interface TypedObjectFactory extends ObjectFactory {
        /**
         * This method loads objects by searching for classes in the given path.
         *
         * @param path the full service path
         * @param requiredType the requiredType any objects must implement
         * @return a newly created instance of the requiredType
         */
        <T> T create(String path, Class<T> requiredType)
                throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException;
    }

    private final String path;
    private final Class<T> requiredType;
    private final ConcurrentMap<String, Class<?>> classMap = new ConcurrentHashMap<String, Class<?>>();

    /**
     * @param path The path to search for impls
     * @param requiredType Required interface type that any impl must implement
     */
    public TypedFactoryFinder(String path, Class<T> requiredType) {
        this.path = Objects.requireNonNull(path);
        this.requiredType = Objects.requireNonNull(requiredType);
    }

    /**
     * Creates a new instance of the given key
     *
     * @param key is the key to add to the path to find a text file containing
     *                the factory name
     * @return a newly created instance
     */
    public T newInstance(String key) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
        final String resolvedPath = resolvePath(key);
        final ObjectFactory objectFactory = FactoryFinder.getObjectFactory();

        if (objectFactory instanceof TypedObjectFactory) {
            return ((TypedObjectFactory) objectFactory).create(resolvedPath, requiredType);
        }

        if (isStandaloneObjectFactory(objectFactory)) {
            return createStandalone(resolvedPath);
        }

        // A custom ObjectFactory has no way to validate the class before creating it,
        // so at least make sure the created object is of the required type
        final Object instance = objectFactory.create(resolvedPath);
        if (instance != null) {
            validateClass(instance.getClass(), requiredType);
        }
        return requiredType.cast(instance);
    }

    Class<T> getRequiredType() {
        return requiredType;
    }

    String resolvePath(final String key) throws InstantiationException {
        // Validate the key has no path separators
        if (containsPathSeparators(key)) {
            throw new InstantiationException("Provided key may not contain path separators");
        }

        // Normalize the base path with the given key. This
        // will resolve/remove any relative ".." sections of the path.
        // Example: "/dir1/dir2/dir3/../file" becomes "/dir1/dir2/file"
        final Path resolvedPath = Paths.get(path).resolve(key).normalize();

        // Validate the resolved path is still within the original defined
        // root path and throw an error of it is not.
        if (!resolvedPath.startsWith(path)) {
            throw new InstantiationException("Provided key escapes the FactoryFinder configured directory");
        }

        // replace any backslashes with forward slashes (may happen in some Windows versions)
        return resolvedPath.toString().replace("\\", "/");
    }

    public static boolean containsPathSeparators(String str) {
        // Check for forward and backslash
        return str.contains("/") || str.contains("\\");
    }

    public static void validateClass(Class<?> clazz, Class<?> requiredType) throws InstantiationException {
        // Validate the loaded class is a subclass of the right type
        if (!requiredType.isAssignableFrom(clazz)) {
            throw new InstantiationException("Class " + clazz + " is not assignable to " + requiredType);
        }
    }

    /**
     * The default ObjectFactory is the nested FactoryFinder.StandaloneObjectFactory
     */
    private static boolean isStandaloneObjectFactory(ObjectFactory objectFactory) {
        return objectFactory != null && objectFactory.getClass().getDeclaringClass() == FactoryFinder.class;
    }

    /**
     * Same lookup as the default FactoryFinder.StandaloneObjectFactory, but the class
     * is validated against the required type before it is cached and instantiated.
     */
    private T createStandalone(final String resolvedPath) throws InstantiationException, IllegalAccessException, ClassNotFoundException, IOException {
        Class<?> clazz = classMap.get(resolvedPath);
        if (clazz == null) {
            clazz = loadClass(loadProperties(resolvedPath).getProperty("class"));
            // no reason to cache if invalid so validate before caching
            validateClass(clazz, requiredType);
            classMap.put(resolvedPath, clazz);
        }
        return requiredType.cast(clazz.newInstance());
    }

    static Class<?> loadClass(String className) throws ClassNotFoundException, IOException {
        if (className == null) {
            throw new IOException("Expected property is missing: class");
        }
        Class<?> clazz = null;
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        if (loader != null) {
            try {
                clazz = loader.loadClass(className);
            } catch (ClassNotFoundException e) {
                // ignore
            }
        }
        if (clazz == null) {
            clazz = FactoryFinder.class.getClassLoader().loadClass(className);
        }

        return clazz;
    }

    static Properties loadProperties(String uri) throws IOException {
        // lets try the thread context class loader first
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        if (classLoader == null) {
            classLoader = FactoryFinder.class.getClassLoader();
        }
        InputStream in = classLoader.getResourceAsStream(uri);
        if (in == null) {
            in = FactoryFinder.class.getClassLoader().getResourceAsStream(uri);
            if (in == null) {
                throw new IOException("Could not find factory class for resource: " + uri);
            }
        }

        // lets load the file
        try (BufferedInputStream reader = new BufferedInputStream(in)) {
            Properties properties = new Properties();
            properties.load(reader);
            return properties;
        }
    }
}
