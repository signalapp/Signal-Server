/*
 * Copyright 2023 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.grpc;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.whispersystems.textsecuregcm.grpc.GrpcTestUtils.assertRateLimitExceeded;
import static org.whispersystems.textsecuregcm.grpc.GrpcTestUtils.assertStatusException;

import com.google.i18n.phonenumbers.PhoneNumberUtil;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junitpioneer.jupiter.cartesian.CartesianTest;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.signal.chat.credentials.CredentialsGrpc;
import org.signal.chat.credentials.ExternalServiceType;
import org.signal.chat.credentials.GetContentProxyTokenKeyRequest;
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
import org.signal.libsignal.protocol.IdentityKey;
import org.signal.libsignal.protocol.InvalidKeyException;
import org.signal.libsignal.protocol.ServiceId;
import org.signal.libsignal.protocol.ecc.ECKeyPair;
import org.signal.libsignal.protocol.ecc.ECPublicKey;
import org.signal.libsignal.zkgroup.GenericServerSecretParams;
import org.signal.libsignal.zkgroup.ServerSecretParams;
import org.signal.libsignal.zkgroup.auth.AuthCredentialWithPniResponse;
import org.signal.libsignal.zkgroup.auth.ClientZkAuthOperations;
import org.signal.libsignal.zkgroup.auth.ServerZkAuthOperations;
import org.signal.libsignal.zkgroup.calllinks.CallLinkAuthCredentialResponse;
import org.signal.libsignal.zkgroup.calllinks.CreateCallLinkCredentialRequestContext;
import org.whispersystems.textsecuregcm.auth.CertificateGenerator;
import org.whispersystems.textsecuregcm.auth.ExternalServiceCredentials;
import org.whispersystems.textsecuregcm.auth.ExternalServiceCredentialsGenerator;
import org.whispersystems.textsecuregcm.auth.PrivacyPassIssuerClient;
import org.whispersystems.textsecuregcm.auth.TokenRequestsRejectedException;
import org.whispersystems.textsecuregcm.configuration.dynamic.DynamicConfiguration;
import org.whispersystems.textsecuregcm.configuration.dynamic.DynamicContentProxyTokensConfiguration;
import org.whispersystems.textsecuregcm.controllers.CertificateController;
import org.whispersystems.textsecuregcm.controllers.RateLimitExceededException;
import org.whispersystems.textsecuregcm.entities.MessageProtos;
import org.whispersystems.textsecuregcm.limits.RateLimiter;
import org.whispersystems.textsecuregcm.limits.RateLimiters;
import org.whispersystems.textsecuregcm.storage.Account;
import org.whispersystems.textsecuregcm.storage.AccountsManager;
import org.whispersystems.textsecuregcm.storage.DynamicConfigurationManager;
import org.whispersystems.textsecuregcm.util.MockUtils;
import org.whispersystems.textsecuregcm.util.TestClock;
import org.whispersystems.textsecuregcm.util.TestRandomUtil;
import org.whispersystems.textsecuregcm.util.UUIDUtil;

public class CredentialsGrpcServiceTest
    extends SimpleBaseGrpcTest<CredentialsGrpcService, CredentialsGrpc.CredentialsBlockingStub> {

  private static final int TRUNCATED_TOKEN_KEY_ID = ThreadLocalRandom.current().nextInt(256);

  @Mock
  private AccountsManager accountsManager;

  @Mock
  private RateLimiters rateLimiters;

  @Mock
  private PrivacyPassIssuerClient privacyPassIssuerClient;

  @Mock
  private DynamicConfigurationManager<DynamicConfiguration> dynamicConfigurationManager;

  @Mock
  private DynamicConfiguration dynamicConfiguration;

  @Mock
  private Account authenticatedAccount;

  private static final ExternalServiceCredentialsGenerator DIRECTORY_CREDENTIALS_GENERATOR = Mockito.spy(ExternalServiceCredentialsGenerator
      .builder(TestRandomUtil.nextBytes(32))
      .withUserDerivationKey(TestRandomUtil.nextBytes(32))
      .prependUsername(false)
      .truncateSignature(false)
      .build());

  private static final ExternalServiceCredentialsGenerator PAYMENTS_CREDENTIALS_GENERATOR = Mockito.spy(ExternalServiceCredentialsGenerator
      .builder(TestRandomUtil.nextBytes(32))
      .prependUsername(true)
      .build());

  private static final UUID AUTHENTICATED_PNI = UUID.randomUUID();
  private static final String PHONE_NUMBER = PhoneNumberUtil.getInstance().format(
      PhoneNumberUtil.getInstance().getExampleNumber("US"), PhoneNumberUtil.PhoneNumberFormat.E164);

  private static ECKeyPair IDENTITY_KEY_PAIR;

  private static ECKeyPair SERVER_KEY_PAIR;
  private static MessageProtos.ServerCertificate SIGNED_SERVER_CERTIFICATE;

  private static ServerSecretParams SERVER_SECRET_PARAMS;
  private static GenericServerSecretParams GENERIC_SERVER_SECRET_PARAMS;
  private static ServerZkAuthOperations SERVER_ZK_AUTH_OPERATIONS;

  private static final Clock CLOCK = TestClock.pinned(Instant.now());

  @BeforeAll
  static void setUpBeforeAll() {
    IDENTITY_KEY_PAIR = ECKeyPair.generate();

    final ECKeyPair caKeyPair = ECKeyPair.generate();
    SERVER_KEY_PAIR = ECKeyPair.generate();

    final MessageProtos.ServerCertificate.Certificate serverCertificate =
        MessageProtos.ServerCertificate.Certificate.newBuilder()
            .setId(ThreadLocalRandom.current().nextInt())
            .setKey(ByteString.copyFrom(SERVER_KEY_PAIR.getPublicKey().serialize()))
            .build();

    final byte[] signature = caKeyPair.getPrivateKey().calculateSignature(serverCertificate.toByteArray());

    SIGNED_SERVER_CERTIFICATE = MessageProtos.ServerCertificate.newBuilder()
        .setCertificate(ByteString.copyFrom(serverCertificate.toByteArray()))
        .setSignature(ByteString.copyFrom(signature))
        .build();

    SERVER_SECRET_PARAMS = ServerSecretParams.generate();
    GENERIC_SERVER_SECRET_PARAMS = GenericServerSecretParams.generate();
    SERVER_ZK_AUTH_OPERATIONS = new ServerZkAuthOperations(SERVER_SECRET_PARAMS);
  }

  @BeforeEach
  void setUp() {
    when(authenticatedAccount.getAccountIdentifier()).thenReturn(AUTHENTICATED_ACI);
    when(authenticatedAccount.getNumber()).thenReturn(Optional.of(PHONE_NUMBER));
    when(authenticatedAccount.getPhoneNumberIdentifier()).thenReturn(Optional.of(AUTHENTICATED_PNI));
    when(authenticatedAccount.getAccountIdentityKey())
        .thenReturn(new IdentityKey(IDENTITY_KEY_PAIR.getPublicKey()));

    when(accountsManager.getByAccountIdentifier(AUTHENTICATED_ACI)).thenReturn(Optional.of(authenticatedAccount));

    when(dynamicConfigurationManager.getConfiguration()).thenReturn(dynamicConfiguration);
    when(dynamicConfiguration.getContentProxyTokensConfiguration())
        .thenReturn(new DynamicContentProxyTokensConfiguration(true));
  }

  @Override
  protected CredentialsGrpcService createServiceBeforeEachTest() {
    final CertificateGenerator certificateGenerator;
    try {
      certificateGenerator = new CertificateGenerator(SIGNED_SERVER_CERTIFICATE.toByteArray(),
          SERVER_KEY_PAIR.getPrivateKey(),
          1,
          false);
    } catch (final InvalidProtocolBufferException e) {
      throw new UncheckedIOException(e);
    }

    return new CredentialsGrpcService(accountsManager,
        certificateGenerator,
        SERVER_ZK_AUTH_OPERATIONS,
        GENERIC_SERVER_SECRET_PARAMS,
        rateLimiters,
        CLOCK,
        Map.of(
            ExternalServiceType.EXTERNAL_SERVICE_TYPE_DIRECTORY, DIRECTORY_CREDENTIALS_GENERATOR,
            ExternalServiceType.EXTERNAL_SERVICE_TYPE_PAYMENTS, PAYMENTS_CREDENTIALS_GENERATOR
        ),
        privacyPassIssuerClient,
        dynamicConfigurationManager);
  }

  static Stream<Arguments> testSuccess() {
    return Stream.of(
        Arguments.of(ExternalServiceType.EXTERNAL_SERVICE_TYPE_DIRECTORY, DIRECTORY_CREDENTIALS_GENERATOR),
        Arguments.of(ExternalServiceType.EXTERNAL_SERVICE_TYPE_PAYMENTS, PAYMENTS_CREDENTIALS_GENERATOR)
    );
  }

  @ParameterizedTest
  @MethodSource
  public void testSuccess(
      final ExternalServiceType externalServiceType,
      final ExternalServiceCredentialsGenerator credentialsGenerator) {
    final RateLimiter limiter = mock(RateLimiter.class);
    when(rateLimiters.forDescriptor(eq(RateLimiters.For.EXTERNAL_SERVICE_CREDENTIALS))).thenReturn(limiter);
    final GetExternalServiceCredentialsResponse artResponse = authenticatedServiceStub().getExternalServiceCredentials(
        GetExternalServiceCredentialsRequest.newBuilder()
            .setExternalService(externalServiceType)
            .build());
    final Optional<Long> artValidation = credentialsGenerator.validateAndGetTimestamp(
        new ExternalServiceCredentials(artResponse.getUsername(), artResponse.getPassword()));
    assertTrue(artValidation.isPresent());
  }

  @ParameterizedTest
  @ValueSource(ints = { -1, 0, 1000 })
  public void testUnrecognizedService(final int externalServiceTypeValue) {
    assertStatusException(Status.INVALID_ARGUMENT, () -> authenticatedServiceStub().getExternalServiceCredentials(
        GetExternalServiceCredentialsRequest.newBuilder()
            .setExternalServiceValue(externalServiceTypeValue)
            .build()));
  }

  @Test
  public void testInvalidRequest() {
    assertStatusException(Status.INVALID_ARGUMENT, () -> authenticatedServiceStub().getExternalServiceCredentials(
        GetExternalServiceCredentialsRequest.newBuilder()
            .build()));
  }

  @Test
  public void testRateLimitExceeded() {
    final Duration retryAfter = MockUtils.updateRateLimiterResponseToFail(
        rateLimiters, RateLimiters.For.EXTERNAL_SERVICE_CREDENTIALS, AUTHENTICATED_ACI, Duration.ofSeconds(100));
    Mockito.reset(DIRECTORY_CREDENTIALS_GENERATOR);
    assertRateLimitExceeded(
        retryAfter,
        () -> authenticatedServiceStub().getExternalServiceCredentials(
            GetExternalServiceCredentialsRequest.newBuilder()
                .setExternalService(ExternalServiceType.EXTERNAL_SERVICE_TYPE_DIRECTORY)
                .build()),
        DIRECTORY_CREDENTIALS_GENERATOR
    );
  }

  /**
   * `ExternalServiceDefinitions` enum is supposed to have entries for all values in `ExternalServiceType`,
   * except for the `EXTERNAL_SERVICE_TYPE_UNSPECIFIED` and `UNRECOGNIZED`.
   * This test makes sure that is the case.
   */
  @ParameterizedTest
  @EnumSource(mode = EnumSource.Mode.EXCLUDE, names = { "UNRECOGNIZED", "EXTERNAL_SERVICE_TYPE_UNSPECIFIED" })
  public void testHaveExternalServiceDefinitionForServiceTypes(final ExternalServiceType externalServiceType) {
    assertTrue(
        Arrays.stream(ExternalServiceDefinitions.values()).anyMatch(v -> v.externalService() == externalServiceType),
        "`ExternalServiceDefinitions` enum entry is missing for the `%s` value of `ExternalServiceType`".formatted(externalServiceType)
    );
  }

  @Test
  void getDeliveryCertificate() throws InvalidProtocolBufferException, InvalidKeyException {
    final GetDeliveryCertificateResponse response =
        authenticatedServiceStub().getDeliveryCertificate(GetDeliveryCertificateRequest.getDefaultInstance());

    checkDeliveryCertificate(response.getCertificateWithE164().toByteArray(), true);
    checkDeliveryCertificate(response.getCertificateWithoutE164().toByteArray(), false);
  }

  private static void checkDeliveryCertificate(final byte[] deliveryCertificate, final boolean expectE164)
      throws InvalidProtocolBufferException, InvalidKeyException {
    final MessageProtos.SenderCertificate senderCertificateHolder =
        MessageProtos.SenderCertificate.parseFrom(deliveryCertificate);

    final MessageProtos.SenderCertificate.Certificate senderCertificate =
        MessageProtos.SenderCertificate.Certificate.parseFrom(senderCertificateHolder.getCertificate());

    final MessageProtos.ServerCertificate.Certificate serverCertificate =
        MessageProtos.ServerCertificate.Certificate.parseFrom(SIGNED_SERVER_CERTIFICATE.getCertificate());

    assertEquals(serverCertificate.getId(), senderCertificate.getSignerId());

    final ECPublicKey serverPublicKey = new ECPublicKey(serverCertificate.getKey().toByteArray());

    assertTrue(serverPublicKey.verifySignature(senderCertificateHolder.getCertificate().toByteArray(),
        senderCertificateHolder.getSignature().toByteArray()));

    assertEquals(expectE164, senderCertificate.hasSenderE164());

    if (expectE164) {
      assertEquals(PHONE_NUMBER, senderCertificate.getSenderE164());
    }

    assertEquals(AUTHENTICATED_DEVICE_ID, senderCertificate.getSenderDevice());
    assertTrue(senderCertificate.hasSenderUuid());
    assertEquals(UUIDUtil.toByteString(AUTHENTICATED_ACI), senderCertificate.getSenderUuid());
    assertArrayEquals(senderCertificate.getIdentityKey().toByteArray(),
        new IdentityKey(IDENTITY_KEY_PAIR.getPublicKey()).serialize());
  }

  @Test
  void getDeliveryCertificateAccountHasNoNumber() throws InvalidProtocolBufferException, InvalidKeyException {
    when(authenticatedAccount.getNumber()).thenReturn(Optional.empty());

    final GetDeliveryCertificateResponse response =
        authenticatedServiceStub().getDeliveryCertificate(GetDeliveryCertificateRequest.getDefaultInstance());

    assertTrue(response.getCertificateWithE164().isEmpty());
    checkDeliveryCertificate(response.getCertificateWithoutE164().toByteArray(), false);
  }

  @CartesianTest
  @ValueSource(ints = {0, 1, 2, 3, 4, 5, 6, 7})
  void getGroupCredentials(
      @CartesianTest.Values(ints = {0, 1, 2, 3, 4, 5, 6, 7}) final int redemptionEndOffsetDays,
      @CartesianTest.Values(booleans = {true, false}) final boolean accountHasPhoneNumber
  ) {

    final Account account = mock(Account.class);
    when(account.getAccountIdentifier()).thenReturn(AUTHENTICATED_ACI);
    when(account.getAccountIdentityKey())
        .thenReturn(new IdentityKey(IDENTITY_KEY_PAIR.getPublicKey()));
    when(account.getPhoneNumberIdentifier()).thenReturn(
        Optional.ofNullable(accountHasPhoneNumber ? AUTHENTICATED_PNI : null));

    final byte[] authCredentialSalt;
    if (accountHasPhoneNumber) {
      authCredentialSalt = null;
    } else {
      authCredentialSalt = TestRandomUtil.nextBytes(16);
    }
    when(account.getAuthCredentialSalt()).thenReturn(Optional.ofNullable(authCredentialSalt));

    when(accountsManager.getByAccountIdentifier(AUTHENTICATED_ACI)).thenReturn(Optional.of(account));


    final Instant startOfDay = CLOCK.instant().truncatedTo(ChronoUnit.DAYS);

    final GetGroupCredentialsResponse response =
        authenticatedServiceStub().getGroupCredentials(GetGroupCredentialsRequest.newBuilder()
            .setRedemptionStartSeconds(startOfDay.getEpochSecond())
            .setRedemptionEndSeconds(startOfDay.plus(Duration.ofDays(redemptionEndOffsetDays)).getEpochSecond())
            .build());

    assertEquals(redemptionEndOffsetDays + 1, response.getGroupCredentialsCount());
    assertEquals(redemptionEndOffsetDays + 1, response.getCallLinkAuthCredentialsCount());

    if (accountHasPhoneNumber) {
      assertEquals(AUTHENTICATED_PNI, UUIDUtil.fromByteString(response.getPni()));
    } else {
      assertTrue(response.getPni().isEmpty());
    }

    final ClientZkAuthOperations clientZkAuthOperations =
        new ClientZkAuthOperations(SERVER_SECRET_PARAMS.getPublicParams());

    for (int i = 0; i < redemptionEndOffsetDays; i++) {
      final Instant redemptionTime = startOfDay.plus(Duration.ofDays(i));
      assertEquals(redemptionTime.getEpochSecond(), response.getGroupCredentials(i).getRedemptionTime());
      assertEquals(redemptionTime.getEpochSecond(), response.getCallLinkAuthCredentials(i).getRedemptionTime());

      final int index = i;

      if (accountHasPhoneNumber) {
        assertDoesNotThrow(() -> {
          clientZkAuthOperations.receiveAuthCredentialWithPniAsServiceId(
              new ServiceId.Aci(AUTHENTICATED_ACI),
              new ServiceId.Pni(AUTHENTICATED_PNI),
              redemptionTime.getEpochSecond(),
              new AuthCredentialWithPniResponse(response.getGroupCredentials(index).getCredential().toByteArray()));
        });
      } else {
        assertDoesNotThrow(() -> clientZkAuthOperations.receiveAuthCredentialWithoutPni(
            new ServiceId.Aci(AUTHENTICATED_ACI),
            authCredentialSalt,
            redemptionTime.getEpochSecond(),
            new AuthCredentialWithPniResponse(response.getGroupCredentials(index).getCredential().toByteArray())));
      }

      assertDoesNotThrow(() -> {
        new CallLinkAuthCredentialResponse(response.getCallLinkAuthCredentials(index).getCredential().toByteArray())
            .receive(new ServiceId.Aci(AUTHENTICATED_ACI), redemptionTime, GENERIC_SERVER_SECRET_PARAMS.getPublicParams());
      });
    }
  }

  @ParameterizedTest
  @MethodSource
  void getGroupCredentialsIllegalRedemptionTimes(final Instant redemptionStart, final Instant redemptionEnd) {
    GrpcTestUtils.assertStatusException(Status.INVALID_ARGUMENT,
        () -> authenticatedServiceStub().getGroupCredentials(GetGroupCredentialsRequest.newBuilder()
            .setRedemptionStartSeconds(redemptionStart.getEpochSecond())
            .setRedemptionEndSeconds(redemptionEnd.getEpochSecond())
            .build()));
  }

  private static Collection<Arguments> getGroupCredentialsIllegalRedemptionTimes() {
    final Instant startOfDay = CLOCK.instant().truncatedTo(ChronoUnit.DAYS);
    
    return List.of(
        Arguments.argumentSet("Start is after end", startOfDay.plus(Duration.ofDays(1)), startOfDay),
        Arguments.argumentSet("Start is in the past", startOfDay.minus(Duration.ofDays(2)), startOfDay),
        Arguments.argumentSet("End is too far in the future", startOfDay,
            startOfDay.plus(CertificateController.MAX_REDEMPTION_DURATION).plus(Duration.ofDays(1))),
        Arguments.argumentSet("Start is not at a day boundary", startOfDay.plusSeconds(17),
            startOfDay.plus(Duration.ofDays(1))),
        Arguments.argumentSet("End is not at a day boundary", startOfDay, startOfDay.plusSeconds(17))
    );
  }

  @Test
  void getCreateCallLinkCredentials() {
    when(rateLimiters.getCreateCallLinkLimiter()).thenReturn(mock(RateLimiter.class));

    final byte[] roomId = TestRandomUtil.nextBytes(32);

    final GetCreateCallLinkCredentialResponse response =
        authenticatedServiceStub().getCreateCallLinkCredential(GetCreateCallLinkCredentialRequest.newBuilder()
            .setCredentialRequest(
                ByteString.copyFrom(CreateCallLinkCredentialRequestContext.forRoom(roomId).getRequest().serialize()))
            .build());

    assertFalse(response.getCredential().isEmpty());
  }

  @Test
  void getCreateCallLinkCredentialsRateLimited() throws RateLimitExceededException {
    final Duration retryAfter = Duration.ofSeconds(71);

    final RateLimiter rateLimiter = mock(RateLimiter.class);
    doThrow(new RateLimitExceededException(retryAfter)).when(rateLimiter).validate(any(UUID.class));

    when(rateLimiters.getCreateCallLinkLimiter()).thenReturn(rateLimiter);

    //noinspection ResultOfMethodCallIgnored
    GrpcTestUtils.assertRateLimitExceeded(retryAfter,
        () -> authenticatedServiceStub().getCreateCallLinkCredential(GetCreateCallLinkCredentialRequest.newBuilder()
            .setCredentialRequest(ByteString.copyFrom(TestRandomUtil.nextBytes(32)))
            .build()));
  }

  @Test
  void getCreateCallLinkCredentialsInvalidRequest() {
    when(rateLimiters.getCreateCallLinkLimiter()).thenReturn(mock(RateLimiter.class));

    GrpcTestUtils.assertStatusException(Status.INVALID_ARGUMENT,
        () -> authenticatedServiceStub().getCreateCallLinkCredential(GetCreateCallLinkCredentialRequest.newBuilder()
            .setCredentialRequest(ByteString.copyFrom(TestRandomUtil.nextBytes(16)))
            .build()));
  }

  @Test
  void getContentProxyTokens() throws RateLimitExceededException, TokenRequestsRejectedException {
    final RateLimiter rateLimiter = mock(RateLimiter.class);
    when(rateLimiters.forDescriptor(RateLimiters.For.CONTENT_PROXY_TOKENS)).thenReturn(rateLimiter);

    final List<byte[]> tokenResponses = List.of(
        TestRandomUtil.nextBytes(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_RESPONSE_LENGTH),
        TestRandomUtil.nextBytes(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_RESPONSE_LENGTH));
    when(privacyPassIssuerClient.issueTokens(any())).thenReturn(tokenResponses);

    final GetContentProxyTokensResponse response =
        authenticatedServiceStub().getContentProxyTokens(GetContentProxyTokensRequest.newBuilder()
            .addTokenRequests(tokenRequest(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_TYPE, TRUNCATED_TOKEN_KEY_ID))
            .addTokenRequests(tokenRequest(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_TYPE, TRUNCATED_TOKEN_KEY_ID))
            .build());

    assertEquals(tokenResponses.stream().map(ByteString::copyFrom).toList(),
        response.getTokenResponses().getTokenResponsesList());
    assertEquals(CredentialsGrpcService.CONTENT_PROXY_TOKEN_TTL.toSeconds(),
        response.getTokenResponses().getTokenTtlSeconds());
    verify(rateLimiter).validate(AUTHENTICATED_ACI, 2);
  }

  @Test
  void getContentProxyTokensIssuerFailure() throws RateLimitExceededException, TokenRequestsRejectedException {
    final RateLimiter rateLimiter = mock(RateLimiter.class);
    when(rateLimiters.forDescriptor(RateLimiters.For.CONTENT_PROXY_TOKENS)).thenReturn(rateLimiter);
    when(privacyPassIssuerClient.issueTokens(any())).thenThrow(new UncheckedIOException(new IOException("test")));

    assertStatusException(Status.UNAVAILABLE,
        () -> authenticatedServiceStub().getContentProxyTokens(GetContentProxyTokensRequest.newBuilder()
            .addTokenRequests(tokenRequest(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_TYPE, TRUNCATED_TOKEN_KEY_ID))
            .addTokenRequests(tokenRequest(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_TYPE, TRUNCATED_TOKEN_KEY_ID))
            .build()));

    verify(rateLimiter).validate(AUTHENTICATED_ACI, 2);
    verify(rateLimiter).restorePermits(AUTHENTICATED_ACI, 2);
  }

  @Test
  void getContentProxyTokensRejected() throws RateLimitExceededException, TokenRequestsRejectedException {
    final RateLimiter rateLimiter = mock(RateLimiter.class);
    when(rateLimiters.forDescriptor(RateLimiters.For.CONTENT_PROXY_TOKENS)).thenReturn(rateLimiter);
    when(privacyPassIssuerClient.issueTokens(any())).thenThrow(new TokenRequestsRejectedException());

    final GetContentProxyTokensResponse response =
        authenticatedServiceStub().getContentProxyTokens(GetContentProxyTokensRequest.newBuilder()
            .addTokenRequests(tokenRequest(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_TYPE, TRUNCATED_TOKEN_KEY_ID))
            .build());

    assertTrue(response.hasTokenRequestsRejected());
    verify(rateLimiter).validate(AUTHENTICATED_ACI, 1);
    verify(rateLimiter).restorePermits(AUTHENTICATED_ACI, 1);
  }

  @Test
  void getContentProxyTokensInvalidTokens() {
    // Only blind RSA (type 0x0002) token requests are supported
    GrpcTestUtils.assertStatusException(Status.INVALID_ARGUMENT,
        () -> authenticatedServiceStub().getContentProxyTokens(GetContentProxyTokensRequest.newBuilder()
            .addTokenRequests(tokenRequest(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_TYPE, TRUNCATED_TOKEN_KEY_ID))
            .addTokenRequests(tokenRequest(0x0001, TRUNCATED_TOKEN_KEY_ID))
            .build()));

    // Every token request in a batch must be blinded with the same token key, so their truncated token key IDs must
    // all match
    GrpcTestUtils.assertStatusException(Status.INVALID_ARGUMENT,
        () -> authenticatedServiceStub().getContentProxyTokens(GetContentProxyTokensRequest.newBuilder()
            .addTokenRequests(tokenRequest(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_TYPE, TRUNCATED_TOKEN_KEY_ID))
            .addTokenRequests(tokenRequest(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_TYPE, TRUNCATED_TOKEN_KEY_ID + 1))
            .build()));
    verifyNoInteractions(privacyPassIssuerClient);
  }

  @Test
  void contentProxyTokensNotEnabled() {
    when(dynamicConfiguration.getContentProxyTokensConfiguration())
        .thenReturn(new DynamicContentProxyTokensConfiguration(false));

    GrpcTestUtils.assertStatusInvalidArgument(() ->
        authenticatedServiceStub().getContentProxyTokenKey(GetContentProxyTokenKeyRequest.getDefaultInstance()));
    GrpcTestUtils.assertStatusInvalidArgument(() ->
        authenticatedServiceStub().getContentProxyTokens(GetContentProxyTokensRequest.newBuilder()
            .addTokenRequests(tokenRequest(PrivacyPassIssuerClient.BLIND_RSA_TOKEN_TYPE, TRUNCATED_TOKEN_KEY_ID))
            .build()));

    verifyNoInteractions(privacyPassIssuerClient);
    verifyNoInteractions(rateLimiters);
  }

  private static ByteString tokenRequest(final int tokenType, final int truncatedTokenKeyId) {
    final int blindedMessageLength = 256;

    return ByteString.copyFrom(ByteBuffer.allocate(Short.BYTES + 1 + blindedMessageLength)
        .putShort((short) tokenType)
        .put((byte) truncatedTokenKeyId)
        .put(TestRandomUtil.nextBytes(blindedMessageLength))
        .array());
  }
}
