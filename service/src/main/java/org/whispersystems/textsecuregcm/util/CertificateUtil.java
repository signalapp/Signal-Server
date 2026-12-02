/*
 * Copyright 2020 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.util;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.security.KeyFactory;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import java.util.Collection;

public class CertificateUtil {

  public static KeyStore buildKeyStoreForPem(final String... caCertificatePems) throws CertificateException {
    try {
      final KeyStore keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
      keyStore.load(null);

      for (int i = 0; i < caCertificatePems.length; i++) {
        final X509Certificate certificate = getCertificate(caCertificatePems[i]);

        if (certificate == null) {
          throw new CertificateException("No certificate found in parsing!");
        }

        keyStore.setCertificateEntry("ca-" + i, certificate);
      }

      return keyStore;
    } catch (IOException | KeyStoreException | NoSuchAlgorithmException ex) {
      throw new CertificateException(ex);
    }
  }

  public static KeyStore buildKeyStoreForClientCertificate(final String clientCertificatePem, final String clientPrivateKeyPem)
      throws CertificateException {
    final Collection<? extends Certificate> certificates = CertificateFactory.getInstance("X.509")
        .generateCertificates(new ByteArrayInputStream(clientCertificatePem.getBytes()));
    if (certificates.size() != 1) {
      throw new CertificateException("Expected exactly one client certificate but found " + certificates.size());
    }
    final X509Certificate certificate = (X509Certificate) certificates.iterator().next();

    final String keyAlgorithm = certificate.getPublicKey().getAlgorithm();

    try {
      final PrivateKey privateKey = getPrivateKey(clientPrivateKeyPem, keyAlgorithm);
      final KeyStore keyStore = KeyStore.getInstance("PKCS12");
      keyStore.load(null, null);
      keyStore.setKeyEntry("client", privateKey, new char[0], new Certificate[]{certificate});
      return keyStore;

    } catch (IOException | KeyStoreException | InvalidKeySpecException | NoSuchAlgorithmException ex) {
      throw new CertificateException(ex);
    }
  }

  public static X509Certificate getCertificate(final String certificatePem) throws CertificateException {
    final CertificateFactory certificateFactory = CertificateFactory.getInstance("X.509");

    try (final ByteArrayInputStream pemInputStream = new ByteArrayInputStream(certificatePem.getBytes())) {
      return (X509Certificate) certificateFactory.generateCertificate(pemInputStream);
    } catch (IOException e) {
      throw new CertificateException(e);
    }
  }

  private static PrivateKey getPrivateKey(final String privateKeyPem, final String algorithm)
      throws NoSuchAlgorithmException, InvalidKeySpecException {
    final byte[] privateKeyBytes = Base64.getMimeDecoder().decode(privateKeyPem
        .replace("-----BEGIN PRIVATE KEY-----", "")
        .replace("-----END PRIVATE KEY-----", ""));

    return KeyFactory.getInstance(algorithm).generatePrivate(new PKCS8EncodedKeySpec(privateKeyBytes));
  }
}
