package com.snowflake.labs.streaming.core.testing;

import java.util.ArrayList;
import java.util.List;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;

/** Captures synthetic diagnostics without sending sentinel payloads to the console. */
public final class CapturedLogs extends AbstractAppender implements AutoCloseable {
  private static final String LOGGER = "com.snowflake.labs.streaming.core";
  private final List<LogEvent> events = new ArrayList<>();
  private final LoggerContext context = (LoggerContext) LogManager.getContext(false);
  private final Configuration configuration = context.getConfiguration();
  private final LoggerConfig previous = configuration.getLoggers().get(LOGGER);

  public CapturedLogs() {
    super("characterization", null, null, false, Property.EMPTY_ARRAY);
    start();
    LoggerConfig logger = new LoggerConfig(LOGGER, Level.DEBUG, false);
    logger.addAppender(this, Level.DEBUG, null);
    configuration.removeLogger(LOGGER);
    configuration.addLogger(LOGGER, logger);
    context.updateLoggers();
  }

  @Override
  public synchronized void append(LogEvent event) {
    events.add(event.toImmutable());
  }

  public synchronized List<LogEvent> events() {
    return new ArrayList<>(events);
  }

  @Override
  public void close() {
    configuration.removeLogger(LOGGER);
    if (previous != null) {
      configuration.addLogger(LOGGER, previous);
    }
    context.updateLoggers();
    stop();
  }
}
