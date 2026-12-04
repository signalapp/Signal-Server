/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package org.whispersystems.textsecuregcm.grpc.net;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.netty.util.test.LeakPresenceExtension;
import java.util.Optional;
import javax.annotation.Nullable;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

@ExtendWith(LeakPresenceExtension.class)
class BoringSslServerKeyManagerTest {

  @ParameterizedTest
  @CsvSource(nullValues = "null", value = {
      "mldsa44, ML-DSA",
      "mldsa65, ML-DSA",
      "mldsa87, ML-DSA",
      "ed25519, EdDSA",
      "ecdsa_secp384r1_sha384, EC",
      "rsa_pss_rsae_sha256, RSA",
      "rsa_pss_rsae_sha512, RSA",
      "rsa_pss_pss_sha256, null",
      "ed448, null",
  })
  void getJdkKeyType(final String signatureAlgorithm, @Nullable final String expectedKeyType) {
    assertEquals(Optional.ofNullable(expectedKeyType), BoringSslServerKeyManager.getJdkKeyType(signatureAlgorithm));
  }

  @ParameterizedTest
  @CsvSource(nullValues = "null", value = {
      "mldsa44, ML-DSA-44",
      "mldsa65, ML-DSA-65",
      "mldsa87, ML-DSA-87",
      "ed25519, null"
  })
  void getMlDsaParameterSet(final String signatureAlgorithm, @Nullable final String expectedParameterSet) {
    assertEquals(Optional.ofNullable(expectedParameterSet),
        BoringSslServerKeyManager.getMlDsaParameterSet(signatureAlgorithm));
  }
}
