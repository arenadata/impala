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

import java.io.File;
import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.util.Hashtable;
import java.util.Locale;

import javax.naming.Context;
import javax.naming.NamingException;
import javax.naming.ldap.InitialLdapContext;
import javax.naming.ldap.LdapContext;
import javax.naming.ldap.Rdn;
import javax.naming.ldap.StartTlsRequest;
import javax.naming.ldap.StartTlsResponse;
import javax.net.SocketFactory;
import javax.net.ssl.SSLSocketFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

/**
 * Validates a user name and password with an LDAP simple bind as the user, the DN built
 * from a pattern (like impalad's --ldap_bind_pattern), e.g.
 * {@code uid=#UID,cn=users,cn=accounts,dc=example,dc=com}. No service account is needed.
 *
 * The password must not cross the network in clear text: use StartTLS (--ldap_tls on an
 * ldap:// URI) or an ldaps:// URI, both trusting --ldap_ca_certificate or the JVM
 * truststore, or allow clear text with --ldap_passwords_in_clear_ok (tests,
 * development). These are impalad's LDAP flags, used even when --enable_ldap_auth is
 * off for HS2. Only simple bind with --ldap_bind_pattern is supported.
 */
public class LdapAuthenticator {
  private static final Logger LOG = LoggerFactory.getLogger(LdapAuthenticator.class);

  static final String UID = "#UID";

  private final String uri_;
  private final String bindPattern_;
  private final boolean startTls_;
  private final SSLSocketFactory startTlsFactory_;
  /** ldaps:// with --ldap_ca_certificate: JNDI uses LdapsSocketFactory. */
  private final boolean ldapsFactory_;
  private final int connectTimeoutMs_;
  private final int readTimeoutMs_;

  public LdapAuthenticator(FlightSqlConfig config) throws IOException {
    uri_ = config.ldapUri;
    bindPattern_ = config.ldapBindPattern;
    Preconditions.checkArgument(!uri_.isEmpty(), "--ldap_uri must be set for LDAP");
    Preconditions.checkArgument(bindPattern_.contains(UID),
        "--ldap_bind_pattern must be set for LDAP and contain %s (Flight SQL supports "
            + "only simple bind)", UID);
    boolean ldaps = uri_.toLowerCase(Locale.ROOT).startsWith("ldaps://");
    // as impalad: --ldap_tls means StartTLS on ldap://, ldaps:// is TLS already
    startTls_ = config.ldapTls && !ldaps;
    Preconditions.checkArgument(ldaps || startTls_ || config.ldapAllowCleartext,
        "LDAP passwords would be sent in clear text: use an ldaps:// --ldap_uri, set "
            + "--ldap_tls, or set --ldap_passwords_in_clear_ok");
    String ca = config.ldapCaCertificate;
    SSLSocketFactory trusting = ca.isEmpty() ? null
        : TlsUtil.socketFactoryTrusting(new File(ca), "--ldap_ca_certificate", false);
    startTlsFactory_ = !startTls_ ? null : new ClosingStartTlsFactory(
        trusting != null ? trusting : (SSLSocketFactory) SSLSocketFactory.getDefault());
    // ldaps://: JNDI opens the TLS connection itself, with a socket factory given by
    // class name
    ldapsFactory_ = ldaps && trusting != null;
    if (ldapsFactory_) LdapsSocketFactory.trust(trusting);
    connectTimeoutMs_ = config.ldapConnectTimeoutMs;
    readTimeoutMs_ = config.ldapReadTimeoutMs;
  }

  /** The bind DN for a user name, the name escaped as an RDN value (RFC 4514). */
  @VisibleForTesting
  String bindDn(String user) {
    return bindPattern_.replace(UID, Rdn.escapeValue(user));
  }

  /**
   * Binds as the user. Returns the user name on success; throws FlightLoginException for
   * wrong credentials, empty values (an empty password is an anonymous bind in LDAP and
   * would "succeed") and for directory errors.
   */
  public String authenticate(String user, String password) throws FlightLoginException {
    if (user == null || user.isEmpty()) {
      throw new FlightLoginException("Empty user name");
    }
    if (password == null || password.isEmpty()) {
      throw new FlightLoginException("Empty password");
    }
    String dn = bindDn(user);
    Hashtable<String, Object> env = new Hashtable<>();
    env.put(Context.INITIAL_CONTEXT_FACTORY, "com.sun.jndi.ldap.LdapCtxFactory");
    env.put(Context.PROVIDER_URL, uri_);
    env.put(Context.REFERRAL, "ignore");
    env.put("com.sun.jndi.ldap.connect.timeout", Integer.toString(connectTimeoutMs_));
    env.put("com.sun.jndi.ldap.read.timeout", Integer.toString(readTimeoutMs_));
    // no pooled connections: every login is a fresh bind
    env.put("com.sun.jndi.ldap.connect.pool", "false");
    if (ldapsFactory_) {
      env.put("java.naming.ldap.factory.socket", LdapsSocketFactory.class.getName());
    }
    LdapContext ctx = null;
    try {
      if (!startTls_) {
        env.put(Context.SECURITY_AUTHENTICATION, "simple");
        env.put(Context.SECURITY_PRINCIPAL, dn);
        env.put(Context.SECURITY_CREDENTIALS, password);
        ctx = new InitialLdapContext(env, null);
      } else {
        // connect without binding, upgrade to TLS, then bind on the TLS connection
        env.put(Context.SECURITY_AUTHENTICATION, "none");
        ctx = new InitialLdapContext(env, null);
        StartTlsResponse tls =
            (StartTlsResponse) ctx.extendedOperation(new StartTlsRequest());
        tls.negotiate(startTlsFactory_);
        ctx.addToEnvironment(Context.SECURITY_AUTHENTICATION, "simple");
        ctx.addToEnvironment(Context.SECURITY_PRINCIPAL, dn);
        ctx.addToEnvironment(Context.SECURITY_CREDENTIALS, password);
        // the bind happens with the next operation
        ctx.getAttributes("", new String[] {"supportedLDAPVersion"});
      }
      return user;
    } catch (javax.naming.AuthenticationException e) {
      throw new FlightLoginException("Invalid username or password");
    } catch (javax.naming.OperationNotSupportedException e) {
      // LDAP 53 (unwillingToPerform): e.g. FreeIPA "Too many failed logins" lockout or a
      // disabled account; the bind is refused whatever the password
      LOG.warn("LDAP login of {} refused by {}: {}", user, uri_, e.getMessage());
      throw new FlightLoginException("Account locked or disabled by the directory");
    } catch (NamingException | IOException e) {
      LOG.warn("LDAP login of {} at {} failed: {}", user, uri_, e.toString());
      throw new FlightLoginException("LDAP server error", e);
    } finally {
      // not tls.close(): the context closes the TLS socket, and with it the connection
      // (ClosingStartTlsFactory)
      if (ctx != null) {
        try { ctx.close(); } catch (NamingException e) { /* nothing left to do */ }
      }
    }
  }

  /**
   * StartTLS socket factory that layers TLS with autoClose: JNDI asks for a layer
   * without it, and closing such a layer waits for the server's close_notify behind the
   * lock of JNDI's reader thread, which is blocked reading the same socket: a login
   * whose bind failed then never returned (seen against ApacheDS). With autoClose the
   * TCP connection is closed with the TLS socket, as every login closes it anyway.
   */
  @VisibleForTesting
  static final class ClosingStartTlsFactory extends SSLSocketFactory {
    private final SSLSocketFactory delegate_;

    ClosingStartTlsFactory(SSLSocketFactory delegate) { delegate_ = delegate; }

    @Override
    public Socket createSocket(Socket s, String host, int port, boolean autoClose)
        throws IOException {
      return delegate_.createSocket(s, host, port, true);
    }

    @Override
    public String[] getDefaultCipherSuites() { return delegate_.getDefaultCipherSuites(); }

    @Override
    public String[] getSupportedCipherSuites() {
      return delegate_.getSupportedCipherSuites();
    }

    @Override
    public Socket createSocket(String host, int port) throws IOException {
      return delegate_.createSocket(host, port);
    }

    @Override
    public Socket createSocket(String host, int port, InetAddress localHost,
        int localPort) throws IOException {
      return delegate_.createSocket(host, port, localHost, localPort);
    }

    @Override
    public Socket createSocket(InetAddress host, int port) throws IOException {
      return delegate_.createSocket(host, port);
    }

    @Override
    public Socket createSocket(InetAddress address, int port, InetAddress localAddress,
        int localPort) throws IOException {
      return delegate_.createSocket(address, port, localAddress, localPort);
    }
  }

  /**
   * The socket factory JNDI uses for ldaps:// (java.naming.ldap.factory.socket takes a
   * class with a static getDefault()): TLS trusting --ldap_ca_certificate. JNDI still
   * checks the server's host name. One LDAP configuration per impalad, so the trusted
   * CA is process-wide.
   */
  public static final class LdapsSocketFactory extends SocketFactory {
    private static volatile SSLSocketFactory delegate_;

    static void trust(SSLSocketFactory factory) { delegate_ = factory; }

    public static SocketFactory getDefault() { return new LdapsSocketFactory(); }

    private static SSLSocketFactory delegate() {
      SSLSocketFactory d = delegate_;
      return d != null ? d : (SSLSocketFactory) SSLSocketFactory.getDefault();
    }

    @Override
    public Socket createSocket() throws IOException { return delegate().createSocket(); }

    @Override
    public Socket createSocket(String host, int port) throws IOException {
      return delegate().createSocket(host, port);
    }

    @Override
    public Socket createSocket(String host, int port, InetAddress localHost,
        int localPort) throws IOException {
      return delegate().createSocket(host, port, localHost, localPort);
    }

    @Override
    public Socket createSocket(InetAddress host, int port) throws IOException {
      return delegate().createSocket(host, port);
    }

    @Override
    public Socket createSocket(InetAddress address, int port, InetAddress localAddress,
        int localPort) throws IOException {
      return delegate().createSocket(address, port, localAddress, localPort);
    }
  }
}
