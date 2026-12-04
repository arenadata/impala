// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.impala.service.flight;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.List;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;

import com.google.common.base.Preconditions;

/** TLS helpers of the Flight SQL endpoint. */
final class TlsUtil {
  private TlsUtil() {}

  /**
   * TLS socket factory trusting the PEM certificate(s) in 'pem' (one CA or a bundle such
   * as /etc/pki/tls/certs/ca-bundle.crt), and also the JVM's truststore if 'alsoJvm'.
   * 'key' names the setting for error messages.
   */
  static SSLSocketFactory socketFactoryTrusting(File pem, String key, boolean alsoJvm)
      throws IOException {
    return socketFactoryTrusting(Collections.singletonList(pem), key, alsoJvm);
  }

  /** As above, trusting the certificates of all 'pems'. */
  static SSLSocketFactory socketFactoryTrusting(List<File> pems, String key,
      boolean alsoJvm) throws IOException {
    try {
      KeyStore trust = KeyStore.getInstance(KeyStore.getDefaultType());
      trust.load(null, null);
      int i = 0;
      for (File pem : pems) {
        Preconditions.checkArgument(pem.canRead(), "%s: cannot read %s", key, pem);
        int before = i;
        try (InputStream in = new FileInputStream(pem)) {
          for (Certificate cert : CertificateFactory.getInstance("X.509")
              .generateCertificates(in)) {
            trust.setCertificateEntry("ca-" + i++, cert);
          }
        } catch (GeneralSecurityException e) {
          throw new IOException("Cannot load " + pem + " (" + key + ")", e);
        }
        Preconditions.checkArgument(i > before, "%s: no certificate in %s", key, pem);
      }
      X509TrustManager bundle = trustManager(trust);
      X509TrustManager tm = alsoJvm ? trustingAny(bundle, trustManager(null)) : bundle;
      SSLContext ssl = SSLContext.getInstance("TLS");
      ssl.init(null, new TrustManager[] {tm}, null);
      return ssl.getSocketFactory();
    } catch (GeneralSecurityException e) {
      throw new IOException("Cannot set up TLS trusting " + pems + " (" + key + ")", e);
    }
  }

  /** The X.509 trust manager for 'trust' (null: the JVM's default truststore). */
  private static X509TrustManager trustManager(KeyStore trust)
      throws GeneralSecurityException {
    TrustManagerFactory tmf =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    tmf.init(trust);
    for (TrustManager tm : tmf.getTrustManagers()) {
      if (tm instanceof X509TrustManager) return (X509TrustManager) tm;
    }
    throw new GeneralSecurityException("No X.509 trust manager");
  }

  /**
   * Trusts a certificate chain any of 'managers' trusts (e.g. the system CA bundle and
   * a private CA imported only into the JVM truststore). The host name is checked by
   * the TLS engine (endpoint identification), not here.
   */
  static X509TrustManager trustingAny(X509TrustManager... managers) {
    List<X509TrustManager> all = Arrays.asList(managers);
    return new X509TrustManager() {
      @Override
      public void checkClientTrusted(X509Certificate[] chain, String authType)
          throws CertificateException {
        check(chain, authType, true);
      }

      @Override
      public void checkServerTrusted(X509Certificate[] chain, String authType)
          throws CertificateException {
        check(chain, authType, false);
      }

      private void check(X509Certificate[] chain, String authType, boolean client)
          throws CertificateException {
        CertificateException first = null;
        for (X509TrustManager tm : all) {
          try {
            if (client) {
              tm.checkClientTrusted(chain, authType);
            } else {
              tm.checkServerTrusted(chain, authType);
            }
            return;
          } catch (CertificateException e) {
            if (first == null) first = e; else first.addSuppressed(e);
          }
        }
        throw first;
      }

      @Override
      public X509Certificate[] getAcceptedIssuers() {
        List<X509Certificate> issuers = new ArrayList<>();
        for (X509TrustManager tm : all) {
          issuers.addAll(Arrays.asList(tm.getAcceptedIssuers()));
        }
        return issuers.toArray(new X509Certificate[0]);
      }
    };
  }

  static final String KEY_HINT = "convert it with: openssl pkcs8 -topk8 -nocrypt "
      + "-in <key> -out <key.pk8>";

  /**
   * The server's private key from --ssl_private_key as unencrypted PKCS#8 PEM, which is
   * what the TLS engine (Netty) reads: PKCS#8 as is, an RSA key in PKCS#1 (BEGIN RSA
   * PRIVATE KEY) converted. Encrypted keys (--ssl_private_key_password_cmd) and EC keys
   * in SEC1 form are rejected with a hint, as are keys that do not load.
   */
  static byte[] serverKeyPkcs8(File keyFile) throws IOException {
    String pem =
        new String(Files.readAllBytes(keyFile.toPath()), StandardCharsets.US_ASCII);
    String flag = "--ssl_private_key " + keyFile;
    if (pem.contains("-----BEGIN ENCRYPTED PRIVATE KEY-----")
        || pem.contains("Proc-Type: 4,ENCRYPTED")) {
      throw new IllegalArgumentException(flag + " is encrypted: Flight SQL needs an "
          + "unencrypted key (--ssl_private_key_password_cmd is not supported); "
          + KEY_HINT);
    }
    byte[] der;
    if (pem.contains("-----BEGIN PRIVATE KEY-----")) {
      der = pemBody(pem, "PRIVATE KEY");
    } else if (pem.contains("-----BEGIN RSA PRIVATE KEY-----")) {
      der = rsaPkcs1ToPkcs8(pemBody(pem, "RSA PRIVATE KEY"));
    } else if (pem.contains("-----BEGIN EC PRIVATE KEY-----")) {
      throw new IllegalArgumentException(flag + " is an EC key in SEC1 form: Flight SQL "
          + "needs PKCS#8; " + KEY_HINT);
    } else {
      throw new IllegalArgumentException(flag + ": no PEM private key");
    }
    if (!loads(der, "RSA") && !loads(der, "EC")) {
      throw new IllegalArgumentException(flag + ": the private key cannot be read; "
          + KEY_HINT);
    }
    return ("-----BEGIN PRIVATE KEY-----\n"
        + Base64.getMimeEncoder(64, new byte[] {'\n'}).encodeToString(der)
        + "\n-----END PRIVATE KEY-----\n").getBytes(StandardCharsets.US_ASCII);
  }

  private static boolean loads(byte[] pkcs8, String algorithm) {
    try {
      KeyFactory.getInstance(algorithm).generatePrivate(new PKCS8EncodedKeySpec(pkcs8));
      return true;
    } catch (GeneralSecurityException e) {
      return false;
    }
  }

  private static byte[] pemBody(String pem, String type) {
    String begin = "-----BEGIN " + type + "-----";
    int start = pem.indexOf(begin) + begin.length();
    int end = pem.indexOf("-----END " + type + "-----", start);
    Preconditions.checkArgument(end > start, "unterminated PEM %s", type);
    try {
      return Base64.getMimeDecoder().decode(pem.substring(start, end));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("malformed PEM " + type, e);
    }
  }

  /** rsaEncryption AlgorithmIdentifier: SEQUENCE { OID 1.2.840.113549.1.1.1, NULL }. */
  private static final byte[] RSA_ALGORITHM = {0x30, 0x0d, 0x06, 0x09, 0x2a, (byte) 0x86,
      0x48, (byte) 0x86, (byte) 0xf7, 0x0d, 0x01, 0x01, 0x01, 0x05, 0x00};

  /** PrivateKeyInfo { version 0, rsaEncryption, OCTET STRING pkcs1 } (RFC 5208). */
  static byte[] rsaPkcs1ToPkcs8(byte[] pkcs1) {
    ByteArrayOutputStream content = new ByteArrayOutputStream();
    content.write(new byte[] {0x02, 0x01, 0x00}, 0, 3);
    content.write(RSA_ALGORITHM, 0, RSA_ALGORITHM.length);
    writeDer(content, 0x04, pkcs1);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    writeDer(out, 0x30, content.toByteArray());
    return out.toByteArray();
  }

  private static void writeDer(ByteArrayOutputStream out, int tag, byte[] value) {
    out.write(tag);
    int n = value.length;
    if (n < 0x80) {
      out.write(n);
    } else {
      int bytes = n > 0xffffff ? 4 : n > 0xffff ? 3 : n > 0xff ? 2 : 1;
      out.write(0x80 | bytes);
      for (int i = bytes - 1; i >= 0; i--) out.write((n >>> (8 * i)) & 0xff);
    }
    out.write(value, 0, n);
  }
}
