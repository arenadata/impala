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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;

import org.apache.directory.server.annotations.CreateLdapServer;
import org.apache.directory.server.annotations.CreateTransport;
import org.apache.directory.server.core.annotations.ApplyLdifFiles;
import org.apache.directory.server.core.annotations.CreateDS;
import org.apache.directory.server.core.annotations.CreatePartition;
import org.apache.directory.server.core.api.DirectoryService;
import org.apache.directory.server.core.factory.DSAnnotationProcessor;
import org.apache.directory.server.factory.ServerAnnotationProcessor;
import org.apache.directory.server.ldap.LdapServer;
import org.apache.directory.server.ldap.handlers.extended.StartTlsHandler;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.Description;

/**
 * LDAP logins with --ldap_tls (StartTLS on ldap://) against an in-process directory with
 * StartTLS and a self-signed certificate: the bind is sent only after the TLS handshake
 * with a server the --ldap_ca_certificate trusts.
 */
public class LdapStartTlsTest {
  private static final String USER = "Test1Ldap";
  private static final String PASSWORD = "12345"; // users.ldif

  @ClassRule
  public static TemporaryFolder folder = new TemporaryFolder();

  @CreateDS(name = "flightStartTlsDS",
      partitions = { @CreatePartition(name = "test", suffix = "dc=myorg,dc=com") })
  @CreateLdapServer(
      transports = { @CreateTransport(protocol = "LDAP", address = "localhost") })
  @ApplyLdifFiles({"users.ldif"})
  static final class Ldap {}

  // a hung StartTLS close (as before the fix) fails the test instead of the build
  @Test(timeout = 60_000)
  public void testStartTlsLogin() throws Exception {
    File cert = folder.newFile("ldap.pem");
    File key = folder.newFile("ldap.key");
    FlightSqlTestServer.selfSignedCertificate(cert, key);
    File keystore = folder.newFile("ldap.p12");
    String password = "keystore-password";
    writePkcs12(cert, key, keystore, password);

    Description d = Description.createSuiteDescription(Ldap.class);
    DirectoryService ds = DSAnnotationProcessor.getDirectoryService(d);
    DSAnnotationProcessor.applyLdifs(d, ds);
    LdapServer ldap = ServerAnnotationProcessor.createLdapServer(d, ds);
    try {
      // the annotation processor starts the server: extended operations are registered
      // when it starts, so restart it with StartTLS (same port)
      ldap.stop();
      ldap.setKeystoreFile(keystore.getPath());
      ldap.setCertificatePassword(password);
      ldap.addExtendedOperationHandler(new StartTlsHandler());
      ldap.start();

      FlightSqlConfig conf =
          ImpalaFlightLdapAuthTest.ldapConf("ldap://localhost:" + ldap.getPort());
      conf.ldapAllowCleartext = false;
      conf.ldapTls = true;
      conf.ldapCaCertificate = cert.getPath();
      LdapAuthenticator auth = new LdapAuthenticator(conf);
      assertEquals(USER, auth.authenticate(USER, PASSWORD));
      // (a wrong password is not checked here: after a failed bind on a StartTLS
      // connection ApacheDS sends no bind response; FreeIPA does)

      // a directory the CA does not vouch for: no bind is sent, whatever the password
      File other = folder.newFile("other.pem");
      FlightSqlTestServer.selfSignedCertificate(other, folder.newFile("other.key"));
      conf.ldapCaCertificate = other.getPath();
      assertLoginFails(new LdapAuthenticator(conf), PASSWORD, "LDAP server error");
    } finally {
      // ApacheDS's stop() can spin in MINA's SSL filter after StartTLS sessions: bounded
      Thread stop = new Thread(() -> {
        ldap.stop();
        try {
          ds.shutdown();
        } catch (Exception e) {
          // a test directory: nothing to clean up beyond its temporary files
        }
      }, "ldap-starttls-stop");
      stop.setDaemon(true);
      stop.start();
      stop.join(10_000);
    }
  }

  private static void assertLoginFails(LdapAuthenticator auth, String password,
      String message) {
    try {
      auth.authenticate(USER, password);
      fail("login succeeded");
    } catch (FlightLoginException e) {
      assertTrue(e.getMessage() + " / " + e.getCause(), e.getMessage().contains(message));
    }
  }

  /** PKCS#12 keystore (the JVM's default type, as ApacheDS loads it) of the pair. */
  private static void writePkcs12(File certPem, File keyPem, File out, String password)
      throws Exception {
    Certificate cert;
    try (InputStream in = Files.newInputStream(certPem.toPath())) {
      cert = CertificateFactory.getInstance("X.509").generateCertificate(in);
    }
    String pem = new String(Files.readAllBytes(keyPem.toPath()), "US-ASCII");
    String body = pem.replace("-----BEGIN PRIVATE KEY-----", "")
        .replace("-----END PRIVATE KEY-----", "");
    PrivateKey key = KeyFactory.getInstance("RSA").generatePrivate(
        new PKCS8EncodedKeySpec(Base64.getMimeDecoder().decode(body)));
    KeyStore ks = KeyStore.getInstance("PKCS12");
    ks.load(null, null);
    ks.setKeyEntry("ldap", key, password.toCharArray(), new Certificate[] {cert});
    try (OutputStream os = new FileOutputStream(out)) {
      ks.store(os, password.toCharArray());
    }
  }
}
