/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.auth;

import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.okJson;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;

import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import io.netty.pkitesting.CertificateBuilder;
import io.netty.pkitesting.X509Bundle;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.whispersystems.textsecuregcm.util.TestClock;
import org.whispersystems.textsecuregcm.util.TestRandomUtil;

class PrivacyPassIssuerClientTest {

  private static final int TOKEN_REQUEST_LENGTH = 259;
  private static final int TOKEN_RESPONSE_ENTRY_LENGTH =
      1 + Short.BYTES + PrivacyPassIssuerClient.BLIND_RSA_TOKEN_RESPONSE_LENGTH;

  @RegisterExtension
  private static final WireMockExtension wireMock = WireMockExtension.newInstance()
      .options(wireMockConfig().dynamicPort())
      .build();

  @Test
  void getTokenKey() throws Exception {
    final TestClock clock = TestClock.pinned(Instant.now());

    final byte[] futureTokenKey = TestRandomUtil.nextBytes(32);
    final byte[] currentTokenKey = TestRandomUtil.nextBytes(32);

    wireMock.stubFor(get(urlEqualTo("/.well-known/private-token-issuer-directory"))
        .willReturn(okJson("""
            {
              "issuer-request-uri": "/token-request",
              "token-keys": [
                {"token-type": 2, "token-key": "%s", "not-before": %d},
                {"token-type": 2, "token-key": "%s", "not-before": %d}
              ]
            }
            """.formatted(
                Base64.getUrlEncoder().encodeToString(futureTokenKey), clock.instant().plusSeconds(1).getEpochSecond(),
                Base64.getUrlEncoder().encodeToString(currentTokenKey), clock.instant().minusSeconds(1).getEpochSecond()))));

    final X509Bundle clientCertificate = new CertificateBuilder()
        .subject("CN=privacy-pass-attester.example.com")
        .setIsCertificateAuthority(true)
        .buildSelfSigned();

    final PrivacyPassIssuerClient client = new PrivacyPassIssuerClient(
        URI.create(wireMock.baseUrl()),
        clientCertificate.getCertificatePEM(),
        clientCertificate.getPrivateKeyPEM(),
        Runnable::run,
        mock(ScheduledExecutorService.class),
        clock);

    assertArrayEquals(currentTokenKey, client.getTokenKey());
  }

  @Test
  void encodeBatchTokenRequest() {
    final byte[] first = TestRandomUtil.nextBytes(TOKEN_REQUEST_LENGTH);
    final byte[] second = TestRandomUtil.nextBytes(TOKEN_REQUEST_LENGTH);

    final byte[] expected = ByteBuffer.allocate(4 + 2 * TOKEN_REQUEST_LENGTH)
        // Indicate the 4-byte varint encoding (uses the 2-bit prefix of 10)
        .putInt(0x80000000 | (2 * TOKEN_REQUEST_LENGTH))
        .put(first)
        .put(second)
        .array();

    assertArrayEquals(expected, PrivacyPassIssuerClient.encodeBatchTokenRequest(List.of(first, second)));
  }

  @Test
  void decodeBatchTokenResponse() throws IOException {
    final byte[] first = TestRandomUtil.nextBytes(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_RESPONSE_LENGTH);
    final byte[] second = TestRandomUtil.nextBytes(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_RESPONSE_LENGTH);

    final byte[] body = ByteBuffer.allocate(2 + 2 * TOKEN_RESPONSE_ENTRY_LENGTH)
        .putShort(twoByteVarint(2 * TOKEN_RESPONSE_ENTRY_LENGTH))
        .put(presentTokenResponse(first))
        .put(presentTokenResponse(second))
        .array();

    final List<byte[]> tokenResponses = PrivacyPassIssuerClient.decodeBatchTokenResponse(body, 2);

    assertEquals(2, tokenResponses.size());
    assertArrayEquals(first, tokenResponses.get(0));
    assertArrayEquals(second, tokenResponses.get(1));
  }

  @Test
  void decodeBatchTokenResponsePartialBatch() {
    final byte[] body = ByteBuffer.allocate(2 + TOKEN_RESPONSE_ENTRY_LENGTH + 1)
        .putShort(twoByteVarint(TOKEN_RESPONSE_ENTRY_LENGTH + 1))
        .put(presentTokenResponse(TestRandomUtil.nextBytes(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_RESPONSE_LENGTH)))
        // An absent TokenResponse
        .put((byte) 0)
        .array();

    assertThrows(IOException.class, () -> PrivacyPassIssuerClient.decodeBatchTokenResponse(body, 2));
  }

  private static short twoByteVarint(final int value) {
    return (short) (0x4000 | value);
  }

  private static byte[] presentTokenResponse(final byte[] blindSignature) {
    return ByteBuffer.allocate(TOKEN_RESPONSE_ENTRY_LENGTH)
        .put((byte) 1) // presence byte
        .putShort((short) PrivacyPassIssuerClient.BLIND_RSA_TOKEN_TYPE)
        .put(blindSignature)
        .array();
  }
}
