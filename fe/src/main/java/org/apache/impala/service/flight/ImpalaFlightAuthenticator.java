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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.apache.arrow.flight.CallHeaders;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.auth2.Auth2Constants;
import org.apache.arrow.flight.auth2.AuthUtilities;
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator;
import org.apache.arrow.flight.auth2.GeneratedBearerTokenAuthenticator;
import org.apache.hadoop.security.authentication.util.KerberosName;
import org.apache.impala.authorization.User;
import org.apache.impala.common.InternalException;
import org.apache.impala.shaded.flight.com.google.common.cache.CacheBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.base.Splitter;

/**
 * Authenticates Flight SQL calls:
 * <ul>
 *   <li>{@code authorization: Basic <user:password>} - LDAP
 *   ({@link LdapAuthenticator})</li>
 *   <li>{@code authorization: Negotiate <token>} - Kerberos/SPNEGO
 *   ({@link SpnegoValidator}); the principal is mapped to the short name with the
 *   auth_to_local rules, as for HiveServer2</li>
 *   <li>after either, the response carries {@code authorization: Bearer <token>}
 *   ({@link GeneratedBearerTokenAuthenticator}), valid on this coordinator for
 *   {@link FlightSqlConfig#tokenTtlMinutes} minutes after its last use; it also
 *   identifies the client for its session state ({@link ClientStates})</li>
 * </ul>
 * --flight_sql_auth_methods (default: those of HS2) lists the enabled methods:
 * {@code kerberos}, {@code ldap}, or {@code none} alone (no authentication: user from
 * the {@code x-user-name} header or "anonymous"; test clusters only, a warning is
 * logged). Without TLS the bearer token travels in clear text (a warning is logged;
 * LDAP needs --ldap_passwords_in_clear_ok). With no method the endpoint does not start.
 * Every failure is reported as UNAUTHENTICATED. At most
 * {@link FlightSqlConfig#maxTokens} tokens are kept: past that the least recently used
 * ones are dropped (their clients log in again).
 */
public class ImpalaFlightAuthenticator implements CallHeaderAuthenticator {
  private static final Logger LOG =
      LoggerFactory.getLogger(ImpalaFlightAuthenticator.class);

  static final String METHODS = FlightSqlConfig.AUTH_METHODS_FLAG;

  static final String NEGOTIATE_PREFIX = "Negotiate ";
  static final String USER_HEADER = "x-user-name";
  static final String ANONYMOUS = "anonymous";

  public enum Method { KERBEROS, LDAP, NONE }

  private final Set<Method> methods_;
  private final LdapAuthenticator ldap_;
  private final SpnegoValidator spnego_;

  /** The authenticator for the endpoint: this one wrapped for bearer tokens. */
  public static CallHeaderAuthenticator create(FlightSqlConfig config)
      throws IOException {
    checkTokenSettings(config);
    ImpalaFlightAuthenticator auth = new ImpalaFlightAuthenticator(config);
    // with none too: the bearer token identifies the client for its session state
    return new GeneratedBearerTokenAuthenticator(auth, CacheBuilder.newBuilder()
        .expireAfterAccess(config.tokenTtlMinutes, TimeUnit.MINUTES)
        .maximumSize(config.maxTokens));
  }

  /** Rejects a token lifetime or limit that is not positive, naming the flag. */
  static void checkTokenSettings(FlightSqlConfig config) {
    Preconditions.checkArgument(config.tokenTtlMinutes > 0, "%s must be positive: %s",
        FlightSqlConfig.TOKEN_TTL_FLAG, config.tokenTtlMinutes);
    Preconditions.checkArgument(config.maxTokens > 0, "%s must be positive: %s",
        FlightSqlConfig.MAX_TOKENS_FLAG, config.maxTokens);
  }

  @VisibleForTesting
  ImpalaFlightAuthenticator(FlightSqlConfig config) throws IOException {
    methods_ = parseMethods(config.authMethods);
    // none and Kerberos without TLS are allowed (test clusters); startIfConfigured logs
    // a warning for each
    // as HS2: passwords only over TLS unless --ldap_passwords_in_clear_ok
    Preconditions.checkArgument(!methods_.contains(Method.LDAP) || config.tls()
        || config.ldapAllowCleartext,
        "LDAP passwords would reach Flight SQL in clear text: set "
            + "--ssl_server_certificate and --ssl_private_key, or "
            + "--ldap_passwords_in_clear_ok");
    ldap_ = methods_.contains(Method.LDAP) ? new LdapAuthenticator(config) : null;
    spnego_ = methods_.contains(Method.KERBEROS)
        ? new SpnegoValidator(config) : null;
    if (spnego_ != null && !KerberosName.hasRulesBeenSet()) {
      // BackendConfig sets the cluster's auth_to_local rules when enabled
      KerberosName.setRules("DEFAULT");
    }
  }

  static final String NO_METHOD = "no authentication method for Flight SQL: impalad "
      + "has neither --principal nor --enable_ldap_auth, and " + METHODS + " is not set";

  static Set<Method> parseMethods(String value) {
    Preconditions.checkArgument(!value.isEmpty(), NO_METHOD);
    Set<Method> methods = EnumSet.noneOf(Method.class);
    for (String m : Splitter.on(',').trimResults().omitEmptyStrings().split(value)) {
      try {
        methods.add(Method.valueOf(m.toUpperCase(Locale.ROOT)));
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException(
            METHODS + ": unknown method '" + m + "' (kerberos, ldap or none)");
      }
    }
    Preconditions.checkArgument(!methods.isEmpty(), NO_METHOD);
    Preconditions.checkArgument(!methods.contains(Method.NONE) || methods.size() == 1,
        "%s: none cannot be combined with other methods", METHODS);
    return methods;
  }

  public Set<Method> getMethods() { return methods_; }

  @Override
  public AuthResult authenticate(CallHeaders headers) {
    String basic =
        AuthUtilities.getValueFromAuthHeader(headers, Auth2Constants.BASIC_PREFIX);
    String negotiate = AuthUtilities.getValueFromAuthHeader(headers, NEGOTIATE_PREFIX);
    try {
      if (basic != null && ldap_ != null) return loggedIn(ldap(basic), "ldap");
      if (negotiate != null && spnego_ != null) {
        return loggedIn(kerberos(negotiate), "kerberos");
      }
      if (methods_.contains(Method.NONE)) {
        String user = headers.get(USER_HEADER);
        return result(user == null || user.trim().isEmpty() ? ANONYMOUS : user.trim());
      }
      if (basic != null) throw unauthenticated("LDAP authentication is not enabled");
      if (negotiate != null) {
        throw unauthenticated("Kerberos authentication is not enabled");
      }
      throw unauthenticated(
          "Missing Flight SQL authorization header (" + accepted() + ")");
    } catch (FlightLoginException e) {
      LOG.info("Flight SQL login failed: {}", e.getMessage());
      throw unauthenticated(e.getMessage());
    } catch (FlightRuntimeException e) {
      throw e;
    } catch (RuntimeException e) {
      // never let an internal error surface as UNKNOWN
      LOG.warn("Flight SQL login failed", e);
      throw unauthenticated("Authentication failed");
    }
  }

  private String ldap(String encoded) throws FlightLoginException {
    final String decoded;
    try {
      decoded = new String(Base64.getDecoder().decode(encoded.trim()),
          StandardCharsets.UTF_8);
    } catch (IllegalArgumentException e) {
      throw new FlightLoginException("Malformed Basic credentials");
    }
    int colon = decoded.indexOf(':');
    if (colon < 0) throw new FlightLoginException("Malformed Basic credentials");
    return ldap_.authenticate(decoded.substring(0, colon), decoded.substring(colon + 1));
  }

  private String kerberos(String token) throws FlightLoginException {
    return shortName(spnego_.validate(token));
  }

  /**
   * The user name of a Kerberos principal by impalad's auth_to_local rules, as HS2's
   * authorization maps it (User.getShortName). A principal no rule maps (e.g. a trusted
   * realm the rules leave out) cannot log in, as it could not use HS2 either.
   */
  @VisibleForTesting
  static String shortName(String principal) throws FlightLoginException {
    String name;
    try {
      name = new User(principal).getShortName();
    } catch (InternalException | RuntimeException e) {
      throw new FlightLoginException("No auth_to_local rule maps principal " + principal,
          e);
    }
    if (name == null || name.isEmpty()) {
      throw new FlightLoginException("No user name for principal " + principal);
    }
    return name;
  }

  private String accepted() {
    StringBuilder sb = new StringBuilder();
    if (ldap_ != null) sb.append("Basic");
    if (spnego_ != null) sb.append(sb.length() > 0 ? " or " : "").append("Negotiate");
    return sb.toString();
  }

  private static AuthResult loggedIn(String user, String method) {
    LOG.info("Flight SQL login: user={} method={}", user, method);
    return result(user);
  }

  private static AuthResult result(String user) {
    return () -> user;
  }

  private static FlightRuntimeException unauthenticated(String message) {
    return CallStatus.UNAUTHENTICATED.withDescription(message).toRuntimeException();
  }
}
