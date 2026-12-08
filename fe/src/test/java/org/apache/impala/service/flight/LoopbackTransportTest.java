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
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.security.PrivilegedActionException;
import java.security.PrivilegedExceptionAction;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import javax.security.auth.Subject;
import javax.security.auth.callback.Callback;
import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.LoginContext;
import javax.security.sasl.AuthorizeCallback;
import javax.security.sasl.Sasl;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.kerby.kerberos.kerb.server.SimpleKdcServer;
import org.apache.thrift.transport.TSaslServerTransport;
import org.apache.thrift.transport.TServerSocket;
import org.apache.thrift.transport.TTransport;
import org.apache.thrift.transport.TTransportException;
import org.apache.thrift.transport.TTransportFactory;
import org.junit.ClassRule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * The HS2 loopback's transports against a fake HS2 behind the same transports as
 * impalad's: TLS with a self-signed certificate, Kerberos SASL (GSSAPI, Kerby KDC) with
 * impala.doas.user; and the startup probe of the loopback.
 */
public class LoopbackTransportTest {
  private static final String REALM = "EXAMPLE.COM";
  private static final String HOST = "localhost";

  @ClassRule
  public static TemporaryFolder folder = new TemporaryFolder();

  private static FlightSqlConfig loopbackConf(int port) {
    FlightSqlConfig conf = new FlightSqlConfig();
    conf.loopbackHost = HOST;
    conf.loopbackPort = port;
    conf.loopbackDoAs = true;
    return conf;
  }

  /** HS2 with a self-signed certificate: the loopback trusts --ssl_server_certificate. */
  @Test
  public void testTlsTrustsTheServerCertificate() throws Exception {
    File cert = folder.newFile("hs2.pem");
    File key = folder.newFile("hs2.key");
    FlightSqlTestServer.selfSignedCertificate(cert, key);
    try (FakeHs2 hs2 = new FakeHs2(
        new TServerSocket(LdapsSocketFactoryTest.tlsServer(cert, key)), null)) {
      FlightSqlConfig conf = loopbackConf(hs2.port);
      conf.loopbackSsl = true;
      conf.sslCertificate = cert.getPath();
      // as impalad without --ssl_client_ca_certificate: a system bundle (if any) that
      // does not know the self-signed certificate
      conf.loopbackCaCertificate =
          FlightSqlConfig.firstReadable(FlightSqlConfig.SYSTEM_CA_BUNDLES);
      conf.loopbackTrustJvmToo = true;
      try (LoopbackSessions sessions =
               LoopbackSessions.create(new LoopbackConfig(conf))) {
        sessions.release(sessions.borrow("alice"));
      }
      assertEquals(1, hs2.opened.size());

      // without it (another impalad's certificate): the handshake fails
      File otherCert = folder.newFile("other.pem");
      FlightSqlTestServer.selfSignedCertificate(otherCert, folder.newFile("other.key"));
      conf.sslCertificate = otherCert.getPath();
      try (LoopbackSessions sessions =
               LoopbackSessions.create(new LoopbackConfig(conf))) {
        sessions.borrow("alice");
        fail("TLS handshake with an untrusted certificate succeeded");
      } catch (LoopbackException e) {
        assertTrue(e.getMessage(), e.isBroken());
      }
      assertEquals(1, hs2.opened.size());
    }
  }

  /**
   * Kerberos SASL as impalad's HS2 does it: the loopback logs in from the keytab as
   * impala/host and opens sessions with impala.doas.user.
   */
  @Test
  public void testKerberosSasl() throws Exception {
    File kdcDir = folder.newFolder("kdc");
    SimpleKdcServer kdc = new SimpleKdcServer();
    kdc.setKdcRealm(REALM);
    kdc.setKdcHost(HOST);
    kdc.setAllowUdp(false);
    kdc.setWorkDir(kdcDir);
    kdc.init();
    String principal = "impala/" + HOST + "@" + REALM;
    File keytab = new File(kdcDir, "impala.keytab");
    kdc.createPrincipal(principal, "impala-password");
    kdc.exportPrincipal(principal, keytab);
    kdc.start();
    String previousKrb5Conf = System.setProperty("java.security.krb5.conf",
        new File(kdcDir, "krb5.conf").getCanonicalPath());
    List<String> authenticated = new CopyOnWriteArrayList<>();
    // first: its login re-reads krb5.conf, which Hadoop's realm lookup below uses
    TTransportFactory transports = saslServer(principal, keytab, authenticated);
    Configuration hadoop = new Configuration();
    hadoop.set("hadoop.security.authentication", "kerberos");
    UserGroupInformation.setConfiguration(hadoop);
    try (FakeHs2 hs2 = new FakeHs2(new TServerSocket(0), transports)) {
      FlightSqlConfig conf = loopbackConf(hs2.port);
      conf.loopbackSsl = false;
      conf.loopbackPrincipal = "impala/_HOST@" + REALM;
      conf.loopbackKeytab = keytab.getPath();
      conf.loopbackDoAs = null; // the default: impala.doas.user with Kerberos
      try (LoopbackSessions sessions =
               LoopbackSessions.create(new LoopbackConfig(conf))) {
        sessions.release(sessions.borrow("alice"));
      }
      assertEquals(1, hs2.opened.size());
      assertEquals("alice", hs2.opened.get(0).getConfiguration()
          .get(LoopbackSession.DOAS_KEY));
      assertEquals(1, authenticated.size());
      assertEquals(principal, authenticated.get(0));
      assertEquals("impala", ImpalaFlightSqlServer.probeUser(conf));
    } finally {
      UserGroupInformation.reset();
      if (previousKrb5Conf == null) {
        System.clearProperty("java.security.krb5.conf");
      } else {
        System.setProperty("java.security.krb5.conf", previousKrb5Conf);
      }
      kdc.stop();
    }
  }

  /**
   * GSSAPI SASL server as 'principal' from 'keytab'; the authenticated client principals
   * go to 'authenticated'.
   */
  private static TTransportFactory saslServer(String principal, File keytab,
      List<String> authenticated) throws Exception {
    javax.security.auth.login.Configuration jaas =
        new javax.security.auth.login.Configuration() {
          @Override
          public AppConfigurationEntry[] getAppConfigurationEntry(String name) {
            Map<String, String> options = new HashMap<>();
            options.put("principal", principal);
            options.put("keyTab", keytab.getPath());
            options.put("useKeyTab", "true");
            options.put("storeKey", "true");
            options.put("doNotPrompt", "true");
            options.put("isInitiator", "false");
            // this test's KDC, even if another test loaded another krb5.conf
            options.put("refreshKrb5Config", "true");
            return new AppConfigurationEntry[] {new AppConfigurationEntry(
                "com.sun.security.auth.module.Krb5LoginModule",
                AppConfigurationEntry.LoginModuleControlFlag.REQUIRED, options)};
          }
        };
    LoginContext login = new LoginContext("hs2", new Subject(), null, jaas);
    login.login();
    Subject subject = login.getSubject();
    Map<String, String> props = new HashMap<>();
    props.put(Sasl.QOP, "auth");
    TSaslServerTransport.Factory sasl = new TSaslServerTransport.Factory();
    sasl.addServerDefinition("GSSAPI", "impala", HOST, props, callbacks -> {
      for (Callback c : callbacks) {
        if (c instanceof AuthorizeCallback) {
          AuthorizeCallback ac = (AuthorizeCallback) c;
          authenticated.add(ac.getAuthenticationID());
          ac.setAuthorized(ac.getAuthenticationID().equals(ac.getAuthorizationID()));
        }
      }
    });
    // the SASL server needs the service's credentials: accepted as its subject
    return new TTransportFactory() {
      @Override
      public TTransport getTransport(TTransport trans) throws TTransportException {
        try {
          return Subject.doAs(subject,
              (PrivilegedExceptionAction<TTransport>) () -> sasl.getTransport(trans));
        } catch (PrivilegedActionException e) {
          throw e.getException() instanceof TTransportException
              ? (TTransportException) e.getException()
              : new TTransportException(e.getException());
        }
      }
    };
  }

  /** Delegation refused (no --authorized_proxy_user_config): reported at once. */
  @Test
  public void testProbeReportsRefusedDelegation() throws Exception {
    AtomicInteger calls = new AtomicInteger();
    LoopbackException e = ImpalaFlightSqlServer.probe(user -> {
      calls.incrementAndGet();
      throw new LoopbackException("User 'impala/host@REALM' is not authorized to "
          + "delegate to 'impala'. User/group delegation is disabled.");
    }, "impala", 1, 60_000);
    assertEquals(1, calls.get());
    String message = ImpalaFlightSqlServer.probeError(e, "impala");
    assertTrue(message, message.contains("--authorized_proxy_user_config"));
    assertTrue(message, message.contains("not authorized to delegate"));
  }

  /** HS2 not listening yet: retried until it is (or until the timeout). */
  @Test
  public void testProbeWaitsForHs2() throws Exception {
    try (FakeHs2 hs2 = new FakeHs2()) {
      FlightSqlConfig conf = loopbackConf(hs2.port);
      conf.loopbackSsl = false;
      AtomicInteger calls = new AtomicInteger();
      try (LoopbackSessions sessions =
               LoopbackSessions.create(new LoopbackConfig(conf))) {
        assertNull(ImpalaFlightSqlServer.probe(user -> {
          if (calls.incrementAndGet() < 3) {
            throw new LoopbackException("Connection refused", true, null);
          }
          return sessions.openUnpooled(user);
        }, "impala", 1, 60_000));
      }
      assertEquals(3, calls.get());
      assertEquals(1, hs2.opened.size());
      assertEquals(1, hs2.closedSessions.get());
      // never listening: the last error after the timeout
      LoopbackException e = ImpalaFlightSqlServer.probe(user -> {
        throw new LoopbackException("Connection refused", true, null);
      }, "impala", 1, 50);
      assertTrue(ImpalaFlightSqlServer.probeError(e, "impala"),
          ImpalaFlightSqlServer.probeError(e, "impala").contains("--hs2_port"));
    }
  }
}
