package com.snowflake.labs.streaming.core.testing;

import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;

/** Generates throwaway RSA keys for tests. */
public final class TestKeys {

  private static String pem;

  private TestKeys() {}

  /** An unencrypted PKCS#8 PEM key, generated once per JVM. */
  public static synchronized String pkcs8Pem() {
    if (pem == null) {
      try {
        KeyPairGenerator gen = KeyPairGenerator.getInstance("RSA");
        gen.initialize(2048);
        byte[] der = gen.generateKeyPair().getPrivate().getEncoded();
        pem =
            "-----BEGIN PRIVATE KEY-----\n"
                + Base64.getMimeEncoder(64, "\n".getBytes()).encodeToString(der)
                + "\n-----END PRIVATE KEY-----\n";
      } catch (NoSuchAlgorithmException e) {
        throw new IllegalStateException(e);
      }
    }
    return pem;
  }
}
