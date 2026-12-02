/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.grpc;

import com.google.common.annotations.VisibleForTesting;
import com.google.protobuf.ByteString;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.signal.chat.common.ZkCredential;
import org.signal.chat.credentials.ExternalServiceType;
import org.signal.chat.credentials.GetContentProxyTokenKeyRequest;
import org.signal.chat.credentials.GetContentProxyTokenKeyResponse;
import org.signal.chat.credentials.GetContentProxyTokensRequest;
import org.signal.chat.credentials.GetContentProxyTokensResponse;
import org.signal.chat.credentials.GetCreateCallLinkCredentialRequest;
import org.signal.chat.credentials.GetCreateCallLinkCredentialResponse;
import org.signal.chat.credentials.GetDeliveryCertificateRequest;
import org.signal.chat.credentials.GetDeliveryCertificateResponse;
import org.signal.chat.credentials.GetExternalServiceCredentialsRequest;
import org.signal.chat.credentials.GetExternalServiceCredentialsResponse;
import org.signal.chat.credentials.GetGroupCredentialsRequest;
import org.signal.chat.credentials.GetGroupCredentialsResponse;
import org.signal.chat.credentials.SimpleCredentialsGrpc;
import org.signal.chat.errors.FailedPrecondition;
import org.signal.libsignal.protocol.ServiceId;
import org.signal.libsignal.zkgroup.GenericServerSecretParams;
import org.signal.libsignal.zkgroup.InvalidInputException;
import org.signal.libsignal.zkgroup.auth.AuthCredentialWithPniResponse;
import org.signal.libsignal.zkgroup.auth.ServerZkAuthOperations;
import org.signal.libsignal.zkgroup.calllinks.CallLinkAuthCredentialResponse;
import org.signal.libsignal.zkgroup.calllinks.CreateCallLinkCredentialRequest;
import org.whispersystems.textsecuregcm.auth.CertificateGenerator;
import org.whispersystems.textsecuregcm.auth.ExternalServiceCredentials;
import org.whispersystems.textsecuregcm.auth.ExternalServiceCredentialsGenerator;
import org.whispersystems.textsecuregcm.auth.PrivacyPassIssuerClient;
import org.whispersystems.textsecuregcm.auth.RedemptionRange;
import org.whispersystems.textsecuregcm.auth.TokenRequestsRejectedException;
import org.whispersystems.textsecuregcm.auth.grpc.AuthenticatedDevice;
import org.whispersystems.textsecuregcm.auth.grpc.AuthenticationUtil;
import org.whispersystems.textsecuregcm.configuration.dynamic.DynamicConfiguration;
import org.whispersystems.textsecuregcm.controllers.RateLimitExceededException;
import org.whispersystems.textsecuregcm.limits.RateLimiter;
import org.whispersystems.textsecuregcm.limits.RateLimiters;
import org.whispersystems.textsecuregcm.redis.RedisOperation;
import org.whispersystems.textsecuregcm.storage.Account;
import org.whispersystems.textsecuregcm.storage.AccountsManager;
import org.whispersystems.textsecuregcm.storage.DynamicConfigurationManager;
import org.whispersystems.textsecuregcm.util.UUIDUtil;

public class CredentialsGrpcService extends SimpleCredentialsGrpc.CredentialsImplBase {

  @VisibleForTesting
  static final Duration CONTENT_PROXY_TOKEN_TTL = Duration.ofDays(5);

  private final AccountsManager accountsManager;
  private final CertificateGenerator certificateGenerator;
  private final ServerZkAuthOperations serverZkAuthOperations;
  private final GenericServerSecretParams serverSecretParams;
  private final RateLimiters rateLimiters;
  private final Clock clock;

  private final Map<ExternalServiceType, ExternalServiceCredentialsGenerator> credentialsGeneratorByType;

  private final PrivacyPassIssuerClient privacyPassIssuerClient;
  private final DynamicConfigurationManager<DynamicConfiguration> dynamicConfigurationManager;

  public CredentialsGrpcService(final AccountsManager accountsManager,
      final CertificateGenerator certificateGenerator,
      final ServerZkAuthOperations serverZkAuthOperations,
      final GenericServerSecretParams serverSecretParams,
      final RateLimiters rateLimiters,
      final Clock clock,
      final Map<ExternalServiceType, ExternalServiceCredentialsGenerator> credentialsGeneratorByType,
      final PrivacyPassIssuerClient privacyPassIssuerClient,
      final DynamicConfigurationManager<DynamicConfiguration> dynamicConfigurationManager) {

    this.accountsManager = accountsManager;
    this.certificateGenerator = certificateGenerator;
    this.serverZkAuthOperations = serverZkAuthOperations;
    this.serverSecretParams = serverSecretParams;
    this.rateLimiters = rateLimiters;
    this.clock = clock;
    this.credentialsGeneratorByType = credentialsGeneratorByType;
    this.privacyPassIssuerClient = privacyPassIssuerClient;
    this.dynamicConfigurationManager = dynamicConfigurationManager;
  }

  @Override
  public GetExternalServiceCredentialsResponse getExternalServiceCredentials(final GetExternalServiceCredentialsRequest request)
      throws RateLimitExceededException {
    final ExternalServiceCredentialsGenerator credentialsGenerator = this.credentialsGeneratorByType
        .get(request.getExternalService());
    if (credentialsGenerator == null) {
      throw GrpcExceptions.fieldViolation("externalService", "Invalid external service type");
    }
    final AuthenticatedDevice authenticatedDevice = AuthenticationUtil.requireAuthenticatedDevice();
    rateLimiters.forDescriptor(RateLimiters.For.EXTERNAL_SERVICE_CREDENTIALS).validate(authenticatedDevice.accountIdentifier());
    final ExternalServiceCredentials externalServiceCredentials = credentialsGenerator
        .generateForUuid(authenticatedDevice.accountIdentifier());
    return GetExternalServiceCredentialsResponse.newBuilder()
        .setUsername(externalServiceCredentials.username())
        .setPassword(externalServiceCredentials.password())
        .build();
  }

  @Override
  public GetDeliveryCertificateResponse getDeliveryCertificate(final GetDeliveryCertificateRequest request) {
    final AuthenticatedDevice authenticatedDevice = AuthenticationUtil.requireAuthenticatedDevice();

    final Account account = accountsManager.getByAccountIdentifier(authenticatedDevice.accountIdentifier())
        .orElseThrow(() -> GrpcExceptions.invalidCredentials("invalid credentials"));

    final GetDeliveryCertificateResponse.Builder responseBuilder = GetDeliveryCertificateResponse.newBuilder()
        .setCertificateWithoutE164(ByteString.copyFrom(
            certificateGenerator.createFor(account, authenticatedDevice.deviceId(), false)));

    if (account.getNumber().isPresent()) {
      responseBuilder.setCertificateWithE164(ByteString.copyFrom(
          certificateGenerator.createFor(account, authenticatedDevice.deviceId(), true)));
    }

    return responseBuilder.build();
  }

  @Override
  public GetGroupCredentialsResponse getGroupCredentials(final GetGroupCredentialsRequest request) {
    final RedemptionRange redemptionRange;

    try {
      redemptionRange = RedemptionRange.inclusive(clock,
          Instant.ofEpochSecond(request.getRedemptionStartSeconds()),
          Instant.ofEpochSecond(request.getRedemptionEndSeconds()));
    } catch (final IllegalArgumentException e) {
      throw GrpcExceptions.invalidArguments(e.getMessage());
    }

    final Account account =
        accountsManager.getByAccountIdentifier(AuthenticationUtil.requireAuthenticatedDevice().accountIdentifier())
            .orElseThrow(() -> GrpcExceptions.invalidCredentials("invalid credentials"));

    final ServiceId.Aci aci = new ServiceId.Aci(account.getAccountIdentifier());
    final Optional<ServiceId.Pni> maybePni = account.getPhoneNumberIdentifier().map(ServiceId.Pni::new);

    final GetGroupCredentialsResponse.Builder responseBuilder = GetGroupCredentialsResponse.newBuilder();

    maybePni.ifPresent(pni -> responseBuilder.setPni(UUIDUtil.toByteString(pni.getRawUUID())));

    for (final Instant redemption : redemptionRange) {
      final AuthCredentialWithPniResponse authCredentialWithPniResponse =
          maybePni.map(pni ->
                  serverZkAuthOperations.issueAuthCredentialWithPniZkc(aci, pni, redemption))
              .orElseGet(() -> serverZkAuthOperations.issueAuthCredentialZkcWithoutPni(aci,
                  account.getAuthCredentialSalt()
                      .orElseThrow(
                          () -> new IllegalStateException("account without PNI must have auth credential salt")),
                  redemption));
      responseBuilder.addGroupCredentials(ZkCredential.newBuilder()
          .setRedemptionTime(redemption.getEpochSecond())
          .setCredential(ByteString.copyFrom(
              authCredentialWithPniResponse.serialize()))
          .build());

      responseBuilder.addCallLinkAuthCredentials(ZkCredential.newBuilder()
          .setRedemptionTime(redemption.getEpochSecond())
          .setCredential(ByteString.copyFrom(
              CallLinkAuthCredentialResponse.issueCredential(aci, redemption, serverSecretParams).serialize()))
          .build());
    }

    return responseBuilder.build();
  }

  @Override
  public GetCreateCallLinkCredentialResponse getCreateCallLinkCredential(final GetCreateCallLinkCredentialRequest request)
      throws RateLimitExceededException {

    final UUID accountIdentifier = AuthenticationUtil.requireAuthenticatedDevice().accountIdentifier();
    rateLimiters.getCreateCallLinkLimiter().validate(accountIdentifier);

    final Instant truncatedDayTimestamp = clock.instant().truncatedTo(ChronoUnit.DAYS);

    try {
      final CreateCallLinkCredentialRequest createCallLinkCredentialRequest =
          new CreateCallLinkCredentialRequest(request.getCredentialRequest().toByteArray());

      return GetCreateCallLinkCredentialResponse.newBuilder()
          .setCredential(ByteString.copyFrom(createCallLinkCredentialRequest.issueCredential(
                  new ServiceId.Aci(accountIdentifier),
                  truncatedDayTimestamp,
                  serverSecretParams)
              .serialize()))
          .build();
    } catch (final InvalidInputException e) {
      throw GrpcExceptions.invalidArguments("Invalid 'create call link credential' request");
    }
  }

  @Override
  public GetContentProxyTokenKeyResponse getContentProxyTokenKey(
      final GetContentProxyTokenKeyRequest request) {
    requireContentProxyTokensEnabled();

    return GetContentProxyTokenKeyResponse.newBuilder()
        .setTokenKey(ByteString.copyFrom(privacyPassIssuerClient.getTokenKey()))
        .build();
  }

  @Override
  public GetContentProxyTokensResponse getContentProxyTokens(
      final GetContentProxyTokensRequest request) throws RateLimitExceededException {

    requireContentProxyTokensEnabled();
    validateTokenRequests(request.getTokenRequestsList());

    final UUID accountIdentifier = AuthenticationUtil.requireAuthenticatedDevice().accountIdentifier();
    final RateLimiter rateLimiter = rateLimiters.forDescriptor(RateLimiters.For.CONTENT_PROXY_TOKENS);
    rateLimiter.validate(accountIdentifier, request.getTokenRequestsCount());

    final List<byte[]> tokenRequests = request.getTokenRequestsList().stream()
        .map(ByteString::toByteArray)
        .toList();

    final List<ByteString> tokenResponses;
    try {
      tokenResponses = privacyPassIssuerClient.issueTokens(tokenRequests).stream()
          .map(ByteString::copyFrom)
          .toList();
    } catch (final TokenRequestsRejectedException e) {
      // If the upstream rejected us, do a best-effort replenish of the permits we used up
      RedisOperation.unchecked(() -> rateLimiter.restorePermits(accountIdentifier, request.getTokenRequestsCount()));
      return GetContentProxyTokensResponse.newBuilder()
          .setTokenRequestsRejected(FailedPrecondition.getDefaultInstance())
          .build();
    } catch (final RuntimeException e) {
      // If we failed to actually issue the tokens, do a best-effort replenish of the permits we used up
      RedisOperation.unchecked(() -> rateLimiter.restorePermits(accountIdentifier, request.getTokenRequestsCount()));
      throw e;
    }

    return GetContentProxyTokensResponse.newBuilder()
        .setTokenResponses(GetContentProxyTokensResponse.TokenResponses.newBuilder()
            .addAllTokenResponses(tokenResponses)
            .setTokenTtlSeconds(CONTENT_PROXY_TOKEN_TTL.toSeconds()))
        .build();
  }

  private void requireContentProxyTokensEnabled() {
    if (!dynamicConfigurationManager.getConfiguration().getContentProxyTokensConfiguration().enabled()) {
      throw GrpcExceptions.invalidArguments("method not allowed");
    }
  }

  private static void validateTokenRequests(final List<ByteString> tokenRequests) {
    final byte truncatedTokenKeyId = tokenRequests.getFirst().byteAt(2);

    for (final ByteString tokenRequest : tokenRequests) {
      final int tokenType = (tokenRequest.byteAt(0) & 0xff) << 8 | (tokenRequest.byteAt(1) & 0xff);

      if (tokenType != PrivacyPassIssuerClient.BLIND_RSA_TOKEN_TYPE) {
        throw GrpcExceptions.fieldViolation("token_requests", "Unsupported token type");
      }

      if (tokenRequest.byteAt(2) != truncatedTokenKeyId) {
        throw GrpcExceptions.fieldViolation("token_requests", "All token requests must use the same token key");
      }
    }
  }
}
