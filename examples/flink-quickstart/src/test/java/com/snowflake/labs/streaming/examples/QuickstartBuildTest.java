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

package com.snowflake.labs.streaming.examples;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilderFactory;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Element;

class QuickstartBuildTest {
  private static Path baseDirectory() {
    return Path.of(System.getProperty("quickstart.basedir"));
  }

  @Test
  void composeUsesTheSameFlinkVersionAsTheBuild() throws Exception {
    String version = System.getProperty("quickstart.flink.version");
    String expectedImage = "image: flink:" + version + "-scala_2.12-java21";
    List<String> images = Files.readAllLines(baseDirectory().resolve("compose.yaml")).stream()
        .map(String::trim).filter(line -> line.startsWith("image:")).toList();
    assertEquals(List.of(expectedImage, expectedImage), images,
        "Update both Compose services when changing the repository Flink version");
  }

  @Test
  void connectorDependencyTracksTheRepositoryVersion() throws Exception {
    var factory = DocumentBuilderFactory.newInstance();
    factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
    factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
    factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
    var document = factory.newDocumentBuilder().parse(baseDirectory().resolve("pom.xml").toFile());
    var dependencies = document.getElementsByTagName("dependency");
    boolean connectorFound = false;
    for (int index = 0; index < dependencies.getLength(); index++) {
      Element dependency = (Element) dependencies.item(index);
      if ("snowpipe-streaming-flink".equals(
          dependency.getElementsByTagName("artifactId").item(0).getTextContent())) {
        assertEquals("${project.version}",
            dependency.getElementsByTagName("version").item(0).getTextContent());
        connectorFound = true;
      }
    }
    assertTrue(connectorFound);
    String readme = Files.readString(baseDirectory().resolve("README.md"));
    assertFalse(readme.contains(System.getProperty("quickstart.connector.version")),
        "Keep connector release numbers out of the quickstart instructions");
    assertTrue(readme.contains("mvn -pl examples/flink-quickstart -am clean package -DskipTests"));
    assertFalse(readme.contains("env -u"));
  }
}
