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

import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.io.InputStream;
import java.nio.file.Files;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import java.util.concurrent.atomic.AtomicReference;

import javax.net.SocketFactory;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;

import org.junit.Test;

/**
 * ldaps:// with --ldap_ca_certificate: JNDI's socket factory (LdapsSocketFactory)
 * trusts that CA. Checked at the TLS level against a TLS server with a self-signed
 * certificate (the in-process directory of the other LDAP tests has no TLS).
 */
public class LdapsSocketFactoryTest {
  @Test
  public void testLdapsTrustsTheConfiguredCa() throws Exception {
    File dir = Files.createTempDirectory("flight-ldaps").toFile();
    File cert = new File(dir, "ldap.pem");
    File key = new File(dir, "ldap.key");
    FlightSqlTestServer.selfSignedCertificate(cert, key);
    try (SSLServerSocket server = tlsServer(cert, key)) {
      AtomicReference<Throwable> serverError = new AtomicReference<>();
      Thread accept = new Thread(() -> {
        for (int i = 0; i < 2; i++) {
          try (SSLSocket s = (SSLSocket) server.accept()) {
            s.startHandshake();
          } catch (Exception e) {
            serverError.compareAndSet(null, e);
          }
        }
      });
      accept.setDaemon(true);
      accept.start();
      int port = server.getLocalPort();

      // without the CA (JVM truststore): the self-signed certificate is refused
      LdapAuthenticator.LdapsSocketFactory.trust(null);
      try (SSLSocket s = (SSLSocket) LdapAuthenticator.LdapsSocketFactory.getDefault()
          .createSocket("localhost", port)) {
        s.startHandshake();
        fail("handshake without the CA succeeded");
      } catch (SSLException e) {
        // expected
      }

      // an ldaps:// authenticator with --ldap_ca_certificate makes JNDI trust it
      FlightSqlConfig conf =
          ImpalaFlightLdapAuthTest.ldapConf("ldaps://localhost:" + port);
      conf.ldapCaCertificate = cert.getPath();
      new LdapAuthenticator(conf);
      SocketFactory jndi = LdapAuthenticator.LdapsSocketFactory.getDefault();
      try (SSLSocket s = (SSLSocket) jndi.createSocket("localhost", port)) {
        s.startHandshake();
        assertTrue(s.getSession().isValid());
      }
      accept.join(10_000);
    } finally {
      LdapAuthenticator.LdapsSocketFactory.trust(null);
      for (File f : dir.listFiles()) f.delete();
      dir.delete();
    }
  }

  /** A TLS server socket on a free port with the PEM certificate and PKCS#8 key. */
  static SSLServerSocket tlsServer(File certPem, File keyPem) throws Exception {
    Certificate cert;
    try (InputStream in = Files.newInputStream(certPem.toPath())) {
      cert = CertificateFactory.getInstance("X.509").generateCertificate(in);
    }
    String pem = new String(Files.readAllBytes(keyPem.toPath()), "US-ASCII");
    String body = pem.replace("-----BEGIN PRIVATE KEY-----", "")
        .replace("-----END PRIVATE KEY-----", "");
    PrivateKey key = KeyFactory.getInstance("RSA").generatePrivate(
        new PKCS8EncodedKeySpec(Base64.getMimeDecoder().decode(body)));
    char[] password = "test".toCharArray();
    KeyStore ks = KeyStore.getInstance("PKCS12");
    ks.load(null, null);
    ks.setKeyEntry("server", key, password, new Certificate[] {cert});
    KeyManagerFactory kmf =
        KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    kmf.init(ks, password);
    SSLContext ctx = SSLContext.getInstance("TLS");
    ctx.init(kmf.getKeyManagers(), null, null);
    return (SSLServerSocket) ctx.getServerSocketFactory().createServerSocket(0);
  }
}
