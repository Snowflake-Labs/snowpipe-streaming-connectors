package com.snowflake.labs.streaming.flink;

import static org.assertj.core.api.Assertions.assertThat;
import java.net.URLClassLoader;
import org.junit.jupiter.api.Test;

class CapacityRuntimeIsolationTest {
  @Test
  void serializedLambdaOwnerDoesNotRequireFakeMethodSignatures() throws Exception {
    ClassLoader parent = CapacityRuntimeIsolationTest.class.getClassLoader();
    try (URLClassLoader loader = new URLClassLoader(new java.net.URL[] {
        CapacityWorkload.class.getProtectionDomain().getCodeSource().getLocation()}, parent) {
      @Override
      protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        if (name.startsWith("com.snowflake.labs.streaming.core.testing.")) { throw new ClassNotFoundException(name); }
        if (name.equals(CapacityWorkload.class.getName())) {
          Class<?> loaded = findLoadedClass(name);
          return loaded == null ? findClass(name) : loaded;
        }
        return super.loadClass(name, resolve);
      }
    }) {
      assertThat(loader.loadClass(CapacityWorkload.class.getName()).getDeclaredMethods()).isNotEmpty();
    }
  }
}
