/*
 * Copyright 2026 Snowflake Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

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
