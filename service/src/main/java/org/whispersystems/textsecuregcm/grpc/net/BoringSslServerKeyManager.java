/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package org.whispersystems.textsecuregcm.grpc.net;

import com.google.common.annotations.VisibleForTesting;
import io.netty.handler.ssl.OpenSsl;
import io.netty.handler.ssl.ReferenceCountedOpenSslEngine;
import io.netty.internal.tcnative.SSL;
import java.net.Socket;
import java.security.AsymmetricKey;
import java.security.Principal;
import java.security.PrivateKey;
import java.security.cert.X509Certificate;
import java.security.spec.NamedParameterSpec;
import java.util.Arrays;
import java.util.Optional;
import javax.annotation.Nullable;
import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.X509ExtendedKeyManager;

/// A server key manager for netty's BoringSSL provider that chooses a key from the client's signature algorithms,
/// enabling support for ML-DSA.
///
///
/// This may be removed once netty's OpenSSL provider selects ML-DSA keys itself. See [netty#18682](https://github.com/netty/netty/pull/18682).
class BoringSslServerKeyManager extends X509ExtendedKeyManager {

  private static final String ML_DSA_KEY_TYPE = "ML-DSA";

  private final X509ExtendedKeyManager delegate;

  @VisibleForTesting
  BoringSslServerKeyManager(final X509ExtendedKeyManager delegate) {
    if (!"BoringSSL".equals(OpenSsl.versionString())) {
      throw new IllegalStateException("BoringSSL required, found " + OpenSsl.versionString());
    }
    this.delegate = delegate;
  }

  /// @throws IllegalArgumentException if `keyManagers` contains no [X509ExtendedKeyManager]
  static BoringSslServerKeyManager wrap(final KeyManager[] keyManagers) throws IllegalArgumentException {
    return Arrays.stream(keyManagers)
        .filter(X509ExtendedKeyManager.class::isInstance)
        .map(X509ExtendedKeyManager.class::cast)
        .findFirst()
        .map(BoringSslServerKeyManager::new)
        .orElseThrow(() -> new IllegalArgumentException("No X509ExtendedKeyManager found"));
  }

  @Override
  public String chooseEngineServerAlias(final String keyType, final Principal[] issuers, final SSLEngine engine) {
    if (!(engine instanceof ReferenceCountedOpenSslEngine openSslEngine)) {
      return delegate.chooseEngineServerAlias(keyType, issuers, engine);
    }

    @Nullable final String[] peerSignatureAlgorithms = SSL.getSigAlgs(openSslEngine.sslPointer());
    if (peerSignatureAlgorithms == null) {
      return null;
    }

    for (final String signatureAlgorithm : peerSignatureAlgorithms) {
      @Nullable final String alias = getJdkKeyType(signatureAlgorithm)
          .map(jdkKeyType -> chooseAlias(jdkKeyType, getMlDsaParameterSet(signatureAlgorithm), issuers, engine))
          .orElse(null);

      if (alias != null) {
        return alias;
      }
    }

    return null;
  }

  /// Chooses an alias for a key of the given type and (if applicable) ML-DSA parameter set
  @Nullable
  @SuppressWarnings("OptionalUsedAsFieldOrParameterType")
  private String chooseAlias(final String jdkKeyType, final Optional<String> mlDsaParameterSet,
      final Principal[] issuers, final SSLEngine engine) {

    if (mlDsaParameterSet.isEmpty()) {
      return delegate.chooseEngineServerAlias(jdkKeyType, issuers, engine);
    }

    // Intentionally ignore the engine, because it doesn't know how to choose ML-DSA keys.
    @Nullable final String alias = delegate.chooseServerAlias(jdkKeyType, issuers, null);
    if (alias == null) {
      return null;
    }

    // Key managers can only be asked for an ML-DSA key, not for one with a specific parameter set, so check the chosen
    // key's parameter set, and look through any other ML-DSA keys if it isn't the requested one
    if (mlDsaParameterSet.equals(getKeyMlDsaParameterSet(alias))) {
      return alias;
    }

    @Nullable final String[] aliases = delegate.getServerAliases(jdkKeyType, issuers);
    if (aliases == null) {
      return null;
    }

    return Arrays.stream(aliases)
        .filter(candidate -> mlDsaParameterSet.equals(getKeyMlDsaParameterSet(candidate)))
        .findFirst()
        .orElse(null);
  }

  /// Returns the ML-DSA parameter set (e.g. `ML-DSA-87`) of the key for the given alias, if it's an ML-DSA key
  private Optional<String> getKeyMlDsaParameterSet(final String alias) {
    @Nullable final X509Certificate[] chain = delegate.getCertificateChain(alias);
    if (chain == null || chain.length == 0 || !ML_DSA_KEY_TYPE.equals(chain[0].getPublicKey().getAlgorithm())) {
      return Optional.empty();
    }

    return chain[0].getPublicKey() instanceof AsymmetricKey key && key.getParams() instanceof NamedParameterSpec spec
        ? Optional.of(spec.getName())
        : Optional.empty();
  }

  /// Maps a [BoringSSL signature algorithm name](https://github.com/google/boringssl/blob/1008a51/ssl/ssl_privkey.cc)
  /// to the JDK key type that can produce it
  @VisibleForTesting
  static Optional<String> getJdkKeyType(final String signatureAlgorithm) {
    if (signatureAlgorithm.startsWith("mldsa")) {
      return Optional.of(ML_DSA_KEY_TYPE);
    } else if (signatureAlgorithm.equals("ed25519")) {
      return Optional.of("EdDSA");
    } else if (signatureAlgorithm.startsWith("ecdsa_")) {
      return Optional.of("EC");
    } else if (signatureAlgorithm.startsWith("rsa_pss_rsae_")) {
      return Optional.of("RSA");
    }

    // We don't need to be exhaustive, because we require TLS 1.3 and only use a limited number of key types.
    return Optional.empty();
  }

  /// Maps a BoringSSL ML-DSA signature algorithm name to its JDK parameter set name
  @VisibleForTesting
  static Optional<String> getMlDsaParameterSet(final String signatureAlgorithm) {
    return switch (signatureAlgorithm) {
      case "mldsa44" -> Optional.of("ML-DSA-44");
      case "mldsa65" -> Optional.of("ML-DSA-65");
      case "mldsa87" -> Optional.of("ML-DSA-87");
      default -> Optional.empty();
    };
  }

  @Override
  public String chooseServerAlias(final String keyType, final Principal[] issuers, final Socket socket) {
    return delegate.chooseServerAlias(keyType, issuers, socket);
  }

  @Override
  public String[] getServerAliases(final String keyType, final Principal[] issuers) {
    return delegate.getServerAliases(keyType, issuers);
  }

  @Override
  public String chooseClientAlias(final String[] keyTypes, final Principal[] issuers, final Socket socket) {
    return delegate.chooseClientAlias(keyTypes, issuers, socket);
  }

  @Override
  public String[] getClientAliases(final String keyType, final Principal[] issuers) {
    return delegate.getClientAliases(keyType, issuers);
  }

  @Override
  public X509Certificate[] getCertificateChain(final String alias) {
    return delegate.getCertificateChain(alias);
  }

  @Override
  public PrivateKey getPrivateKey(final String alias) {
    return delegate.getPrivateKey(alias);
  }
}
