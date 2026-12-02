/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.auth;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Suppliers;
import io.micrometer.core.instrument.Metrics;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.security.cert.CertificateException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Supplier;
import javax.annotation.Nullable;
import org.whispersystems.textsecuregcm.http.FaultTolerantHttpClient;
import org.whispersystems.textsecuregcm.metrics.MetricsUtil;
import org.whispersystems.textsecuregcm.metrics.TlsCertificateExpirationUtil;
import org.whispersystems.textsecuregcm.util.CertificateUtil;
import org.whispersystems.textsecuregcm.util.SystemMapper;

/// A client for a [privacy-pass issuer](https://www.rfc-editor.org/rfc/rfc9576.html#name-issuer-role) that implements
/// the privacy-pass issuance protocol. A [privacy-pass attester](https://www.rfc-editor.org/rfc/rfc9576.html#name-attester-role)
/// uses this client to issue tokens for an origin after it has attested the caller (for example, by verifying that the
/// caller has a valid account). The client also supports fetching the current issuer configuration. The issuer
/// configuration contains the public keys callers use to blind their tokens requests before providing them to the
/// attester.
public class PrivacyPassIssuerClient {
  private static final String RESPONSE_COUNTER_NAME = MetricsUtil.name(PrivacyPassIssuerClient.class, "response");
  private static final String ENDPOINT_TAG_NAME = "endpoint";
  private static final String STATUS_TAG_NAME = "status";

  private static final Duration DIRECTORY_CACHE_DURATION = Duration.ofMinutes(15);
  private static final Duration DIRECTORY_REQUEST_TIMEOUT = Duration.ofSeconds(10);
  private static final Duration ISSUE_TOKENS_REQUEST_TIMEOUT = Duration.ofSeconds(10);

  public static final int BLIND_RSA_TOKEN_TYPE = 2;
  public static final int BLIND_RSA_TOKEN_RESPONSE_LENGTH = 256;
  private static final String BATCH_REQUEST_CONTENT_TYPE = "application/private-token-generic-batch-request";
  private static final String BATCH_RESPONSE_CONTENT_TYPE = "application/private-token-generic-batch-response";

  private final URI directoryUri;
  private final FaultTolerantHttpClient httpClient;
  private final Clock clock;
  private final Supplier<IssuerDirectory> issuerDirectory;

  private record IssuerDirectory(
      @JsonProperty("issuer-request-uri") String issuerRequestUri,
      @JsonProperty("token-keys") List<TokenKey> tokenKeys) {
  }

  private record TokenKey(
      @JsonProperty("token-type") int tokenType,
      @JsonProperty("token-key") String tokenKey,
      @JsonProperty("not-before") @Nullable Instant notBefore) {
  }

  public PrivacyPassIssuerClient(
      final URI issuerUri,
      final String clientCertificatePem,
      final String clientPrivateKeyPem,
      final Executor executor,
      final ScheduledExecutorService retryExecutor,
      final Clock clock) throws CertificateException {

    this.directoryUri = issuerUri.resolve("/.well-known/private-token-issuer-directory");
    this.clock = clock;
    this.httpClient = FaultTolerantHttpClient.newBuilder("privacy-pass-issuer", executor)
        .withRetry(null, retryExecutor)
        .withSecurityProtocol(FaultTolerantHttpClient.SECURITY_PROTOCOL_TLS_1_3)
        .withClientCertificate(clientCertificatePem, clientPrivateKeyPem)
        .build();
    this.issuerDirectory = Suppliers.memoizeWithExpiration(this::fetchIssuerDirectory, DIRECTORY_CACHE_DURATION);

    TlsCertificateExpirationUtil.configureClientCertificateMetrics(PrivacyPassIssuerClient.class,
        CertificateUtil.getCertificate(clientCertificatePem));
  }

  public byte[] getTokenKey() {
    final Instant now = clock.instant();

    // The issuer may publish multiple keys (and does to handle rotation). We select the first key with a `not-before`
    // in the past, as described in https://www.rfc-editor.org/rfc/rfc9578.html#name-configuration
    return issuerDirectory.get().tokenKeys().stream()
        .filter(tokenKey -> tokenKey.tokenType() == BLIND_RSA_TOKEN_TYPE)
        .filter(tokenKey -> tokenKey.notBefore() == null || !tokenKey.notBefore().isAfter(now))
        .findFirst()
        .map(tokenKey -> Base64.getUrlDecoder().decode(tokenKey.tokenKey()))
        .orElseThrow(() -> new UncheckedIOException(new IOException("Issuer directory has no usable token key")));
  }

  // Issues tokens using generic token batch issuance from
  // https://www.ietf.org/archive/id/draft-ietf-privacypass-batched-tokens-10.html#name-generic-token-batch-issuanc
  public List<byte[]> issueTokens(final List<byte[]> tokenRequests) throws TokenRequestsRejectedException {
    final URI tokenRequestUri = directoryUri.resolve(issuerDirectory.get().issuerRequestUri());

    final HttpRequest request = HttpRequest.newBuilder(tokenRequestUri)
        .header("Content-Type", BATCH_REQUEST_CONTENT_TYPE)
        .header("Accept", BATCH_RESPONSE_CONTENT_TYPE)
        .timeout(ISSUE_TOKENS_REQUEST_TIMEOUT)
        .POST(HttpRequest.BodyPublishers.ofByteArray(encodeBatchTokenRequest(tokenRequests)))
        .build();

    try {
      final HttpResponse<byte[]> response = httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray());
      recordResponse("issueTokens", response);

      if (response.statusCode() == 400 || response.statusCode() == 422) {
        throw new TokenRequestsRejectedException();
      }

      if (response.statusCode() != 200) {
        throw new IOException("Issuer returned status " + response.statusCode());
      }

      final String contentType = response.headers().firstValue("Content-Type").orElse(null);
      if (!BATCH_RESPONSE_CONTENT_TYPE.equals(contentType)) {
        throw new IOException("Issuer returned unexpected content type " + contentType);
      }

      return decodeBatchTokenResponse(response.body(), tokenRequests.size());
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  @VisibleForTesting
  static byte[] encodeBatchTokenRequest(final List<byte[]> tokenRequests) {
    final int length = tokenRequests.stream().mapToInt(tokenRequest -> tokenRequest.length).sum();
    final ByteBuffer buffer = ByteBuffer.allocate(Integer.BYTES + length);

    // The vector length is a QUIC variable-length integer (RFC 9000 §16); the top two bits 0b10 select the 4-byte
    // encoding, which holds values up to 2^30 - 1
    buffer.putInt(0x80000000 | length);
    tokenRequests.forEach(buffer::put);

    return buffer.array();
  }

  @VisibleForTesting
  static List<byte[]> decodeBatchTokenResponse(final byte[] body, final int expectedCount)
      throws IOException {

    // Each entry is an optional TokenResponse. Assuming type=0x02 tokens:
    // +------------+---------------+----------------+
    // | present(1) | token_type(2) | blind_sig(256) |
    // +------------+--------------------------------+
    // https://www.ietf.org/archive/id/draft-ietf-privacypass-batched-tokens-10.html#name-issuer-to-client-response-2
    final int entryLength = 1 + Short.BYTES + BLIND_RSA_TOKEN_RESPONSE_LENGTH;

    // We expect every TokenResponse to be present and for a type 2 token, so we can compute the expected length.
    final long expectedLength = (long) expectedCount * entryLength;

    final ByteBuffer buffer = ByteBuffer.wrap(body);
    if (readVarint(buffer) != expectedLength) {
      throw new IOException("Issuer did not issue every requested token");
    }
    if (buffer.remaining() != expectedLength) {
      throw new IOException("Invalid length in batch token response");
    }

    final List<byte[]> tokenResponses = new ArrayList<>(expectedCount);
    for (int i = 0; i < expectedCount; i++) {
      if (buffer.get() != 1 || buffer.getShort() != BLIND_RSA_TOKEN_TYPE) {
        throw new IOException("Batch token response entry " + i + " is absent or not a blind RSA token response");
      }

      final byte[] tokenResponse = new byte[BLIND_RSA_TOKEN_RESPONSE_LENGTH];
      buffer.get(tokenResponse);
      tokenResponses.add(tokenResponse);
    }

    return tokenResponses;
  }

  // https://www.rfc-editor.org/rfc/rfc9000.html#name-variable-length-integer-enc
  private static long readVarint(final ByteBuffer buffer) throws IOException {
    try {
      // The two most significant bits of the first byte are the base-2 logarithm of the encoded length in bytes
      final int length = 1 << ((buffer.get(buffer.position()) & 0xff) >> 6);
      long value = buffer.get() & 0x3f;
      for (int i = 1; i < length; i++) {
        value = (value << 8) | (buffer.get() & 0xff);
      }
      return value;
    } catch (final BufferUnderflowException | IndexOutOfBoundsException e) {
      throw new IOException("Batch token response had invalid varint", e);
    }
  }

  private static void recordResponse(final String endpoint, final HttpResponse<?> response) {
    Metrics.counter(RESPONSE_COUNTER_NAME,
            ENDPOINT_TAG_NAME, endpoint,
            STATUS_TAG_NAME, String.valueOf(response.statusCode()))
        .increment();
  }

  private IssuerDirectory fetchIssuerDirectory() {
    final HttpRequest request = HttpRequest.newBuilder(directoryUri)
        .header("Accept", "application/private-token-issuer-directory")
        .timeout(DIRECTORY_REQUEST_TIMEOUT)
        .GET()
        .build();

    try {
      final HttpResponse<byte[]> response = httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray());
      recordResponse("directory", response);

      if (response.statusCode() != 200) {
        throw new IOException("Issuer directory returned status " + response.statusCode());
      }

      final IssuerDirectory directory = SystemMapper.jsonMapper().readValue(response.body(), IssuerDirectory.class);

      if (directory == null || directory.issuerRequestUri() == null || directory.tokenKeys() == null) {
        throw new IOException("Issuer directory is missing required fields");
      }

      return directory;
    } catch (final IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
