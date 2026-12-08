/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.grpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.google.protobuf.ByteString;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.mockito.Mock;
import org.signal.chat.provisioning.GetProvisioningPublicKeyRequest;
import org.signal.chat.provisioning.GetProvisioningPublicKeyResponse;
import org.signal.chat.provisioning.OpenProvisioningSessionRequest;
import org.signal.chat.provisioning.ProvisioningAnonymousGrpc;
import org.signal.chat.provisioning.ProvisioningGrpc;
import org.signal.chat.provisioning.ProvisioningSessionEvent;
import org.signal.chat.provisioning.ProvisioningSessionStreamClosed;
import org.signal.chat.provisioning.SendProvisioningMessageRequest;
import org.signal.chat.provisioning.SendProvisioningMessageResponse;
import org.whispersystems.textsecuregcm.auth.grpc.MockAuthenticationInterceptor;
import org.whispersystems.textsecuregcm.controllers.RateLimitExceededException;
import org.whispersystems.textsecuregcm.limits.RateLimiter;
import org.whispersystems.textsecuregcm.limits.RateLimiters;
import org.whispersystems.textsecuregcm.push.ProvisioningManager;
import org.whispersystems.textsecuregcm.redis.RedisServerExtension;
import org.whispersystems.textsecuregcm.storage.Device;
import org.whispersystems.textsecuregcm.tests.util.AuthHelper;
import org.whispersystems.textsecuregcm.util.TestRandomUtil;

class ProvisioningGrpcServiceTest {

  @RegisterExtension
  protected static final GrpcServerExtension GRPC_SERVER_EXTENSION_AUTHENTICATED = new GrpcServerExtension();

  @RegisterExtension
  protected static final GrpcServerExtension GRPC_SERVER_EXTENSION_UNAUTHENTICATED = new GrpcServerExtension();

  @RegisterExtension
  static final RedisServerExtension REDIS_EXTENSION = RedisServerExtension.builder().build();

  private final MockAuthenticationInterceptor mockAuthenticationInterceptor = new MockAuthenticationInterceptor();

  private RateLimiters rateLimiters;
  private RateLimiter rateLimiter;
  private ProvisioningManager provisioningManager;

  private ProvisioningGrpcService provisioningGrpcService;
  private ProvisioningGrpc.ProvisioningBlockingStub provisioningStub;
  private ProvisioningAnonymousGrpcService provisioningAnonymousGrpcService;
  private ProvisioningAnonymousGrpc.ProvisioningAnonymousBlockingStub provisioningAnonymousStub;

  @BeforeEach
  public void setUp() throws Exception {
    rateLimiters = mock(RateLimiters.class);
    rateLimiter = mock(RateLimiter.class);
    when(rateLimiters.getMessagesLimiter()).thenReturn(rateLimiter);

    provisioningManager = new ProvisioningManager(REDIS_EXTENSION.getRedisClient());
    provisioningManager.start();

    provisioningGrpcService = new ProvisioningGrpcService(provisioningManager, rateLimiters);

    // set timeout long enough that tests that do send a provisioning envelope
    // pass, but short enough that ones that just sit there time out quickly
    provisioningAnonymousGrpcService = new ProvisioningAnonymousGrpcService(provisioningManager, Duration.ofMillis(500));

    mockAuthenticationInterceptor.setAuthenticatedDevice(AuthHelper.VALID_UUID, Device.PRIMARY_ID);

    final List<ServerInterceptor> authenticatedInterceptors =
      List.of(new ValidatingInterceptor(), mockAuthenticationInterceptor, new ErrorMappingInterceptor(), new ErrorConformanceInterceptor());
    GRPC_SERVER_EXTENSION_AUTHENTICATED.getServiceRegistry()
        .addService(ServerInterceptors.intercept(provisioningGrpcService, authenticatedInterceptors));

    final List<ServerInterceptor> unauthenticatedInterceptors =
        List.of(new ValidatingInterceptor(), new ErrorMappingInterceptor(), new ErrorConformanceInterceptor());
    GRPC_SERVER_EXTENSION_UNAUTHENTICATED.getServiceRegistry()
        .addService(ServerInterceptors.intercept(provisioningAnonymousGrpcService, unauthenticatedInterceptors));

    provisioningStub = ProvisioningGrpc.newBlockingStub(GRPC_SERVER_EXTENSION_AUTHENTICATED.getChannel());
    provisioningAnonymousStub = ProvisioningAnonymousGrpc.newBlockingStub(GRPC_SERVER_EXTENSION_UNAUTHENTICATED.getChannel());
  }

  @AfterEach
  public void checkForLeaks() {
    assertEquals(0, provisioningManager.listenerCount());
  }

  @Test
  public void success() {
    final ByteString publicKey = ByteString.copyFrom(TestRandomUtil.nextBytes(1568));
    final ByteString provisioningMessage = ByteString.copyFrom(TestRandomUtil.nextBytes(64));

    final OpenProvisioningSessionRequest openProvisioningSessionRequest = OpenProvisioningSessionRequest.newBuilder()
        .setPublicKey(publicKey)
        .build();

    final Iterator<ProvisioningSessionEvent> provisioningEvents = provisioningAnonymousStub.openProvisioningSession(openProvisioningSessionRequest);
    final ProvisioningSessionEvent addressEvent = provisioningEvents.next();
    assertTrue(addressEvent.hasAddress());

    final ByteString provisioningAddress = addressEvent.getAddress();

    final GetProvisioningPublicKeyRequest getPublicKeyRequest = GetProvisioningPublicKeyRequest.newBuilder()
        .setAddress(provisioningAddress)
        .build();

    final GetProvisioningPublicKeyResponse getPublicKeyResponse = provisioningStub.getProvisioningPublicKey(getPublicKeyRequest);
    assertEquals(publicKey, getPublicKeyResponse.getPublicKey());

    final SendProvisioningMessageRequest sendMessageRequest = SendProvisioningMessageRequest.newBuilder()
        .setAddress(provisioningAddress)
        .setMessage(provisioningMessage)
        .build();

    final SendProvisioningMessageResponse sendMessageResponse = provisioningStub.sendProvisioningMessage(sendMessageRequest);
    assertEquals(SendProvisioningMessageResponse.ResponseCase.SUCCESS, sendMessageResponse.getResponseCase());

    final ProvisioningSessionEvent messageReceivedEvent = provisioningEvents.next();
    assertEquals(provisioningMessage, messageReceivedEvent.getMessage());

    assertFalse(provisioningEvents.hasNext());
  }

  @Test
  public void noSender() {
    final ByteString publicKey = ByteString.copyFrom(TestRandomUtil.nextBytes(1568));

    final OpenProvisioningSessionRequest openProvisioningSessionRequest = OpenProvisioningSessionRequest.newBuilder()
        .setPublicKey(publicKey)
        .build();

    final Iterator<ProvisioningSessionEvent> provisioningEvents = provisioningAnonymousStub.openProvisioningSession(openProvisioningSessionRequest);
    final ProvisioningSessionEvent addressEvent = provisioningEvents.next();
    assertTrue(addressEvent.hasAddress());

    assertStreamTimeout(provisioningEvents);
  }

  @Test
  public void noRecipient() {
    final ByteString provisioningAddress = ByteString.copyFrom(TestRandomUtil.nextBytes(16));
    final ByteString provisioningMessage = ByteString.copyFrom(TestRandomUtil.nextBytes(64));

    final GetProvisioningPublicKeyRequest getPublicKeyRequest = GetProvisioningPublicKeyRequest.newBuilder()
        .setAddress(provisioningAddress)
        .build();

    final GetProvisioningPublicKeyResponse getPublicKeyResponse = provisioningStub.getProvisioningPublicKey(getPublicKeyRequest);
    assertEquals(GetProvisioningPublicKeyResponse.ResponseCase.NOT_FOUND, getPublicKeyResponse.getResponseCase());

    final SendProvisioningMessageRequest sendMessageRequest = SendProvisioningMessageRequest.newBuilder()
        .setAddress(provisioningAddress)
        .setMessage(provisioningMessage)
        .build();

    final SendProvisioningMessageResponse sendMessageResponse = provisioningStub.sendProvisioningMessage(sendMessageRequest);
    assertEquals(SendProvisioningMessageResponse.ResponseCase.NOT_FOUND, sendMessageResponse.getResponseCase());
  }

  @Test
  public void rateLimited() throws Exception {
    doThrow(new RateLimitExceededException(Duration.ofSeconds(1))).when(rateLimiter).validate(any(UUID.class));

    final ByteString publicKey = ByteString.copyFrom(TestRandomUtil.nextBytes(1568));
    final ByteString provisioningMessage = ByteString.copyFrom(TestRandomUtil.nextBytes(64));

    final OpenProvisioningSessionRequest openProvisioningSessionRequest = OpenProvisioningSessionRequest.newBuilder()
        .setPublicKey(publicKey)
        .build();

    final Iterator<ProvisioningSessionEvent> provisioningEvents = provisioningAnonymousStub.openProvisioningSession(openProvisioningSessionRequest);
    final ProvisioningSessionEvent addressEvent = provisioningEvents.next();
    assertTrue(addressEvent.hasAddress());

    final ByteString provisioningAddress = addressEvent.getAddress();

    final GetProvisioningPublicKeyRequest getPublicKeyRequest = GetProvisioningPublicKeyRequest.newBuilder()
        .setAddress(provisioningAddress)
        .build();

    GrpcTestUtils.assertRateLimitExceeded(
        Duration.ofSeconds(1),
        () -> provisioningStub.getProvisioningPublicKey(getPublicKeyRequest));

    final SendProvisioningMessageRequest sendMessageRequest = SendProvisioningMessageRequest.newBuilder()
        .setAddress(provisioningAddress)
        .setMessage(provisioningMessage)
        .build();

    GrpcTestUtils.assertRateLimitExceeded(
        Duration.ofSeconds(1),
        () -> provisioningStub.sendProvisioningMessage(sendMessageRequest));

    assertStreamTimeout(provisioningEvents);
  }

  @Test
  public void wrongDevice() throws Exception {
    mockAuthenticationInterceptor.setAuthenticatedDevice(AuthHelper.VALID_UUID, (byte) 2);

    final ByteString publicKey = ByteString.copyFrom(TestRandomUtil.nextBytes(1568));
    final ByteString provisioningMessage = ByteString.copyFrom(TestRandomUtil.nextBytes(64));

    final OpenProvisioningSessionRequest openProvisioningSessionRequest = OpenProvisioningSessionRequest.newBuilder()
        .setPublicKey(publicKey)
        .build();

    final Iterator<ProvisioningSessionEvent> provisioningEvents = provisioningAnonymousStub.openProvisioningSession(openProvisioningSessionRequest);
    final ProvisioningSessionEvent addressEvent = provisioningEvents.next();
    assertTrue(addressEvent.hasAddress());

    final ByteString provisioningAddress = addressEvent.getAddress();

    final GetProvisioningPublicKeyRequest getPublicKeyRequest = GetProvisioningPublicKeyRequest.newBuilder()
        .setAddress(provisioningAddress)
        .build();

    GrpcTestUtils.assertStatusException(Status.INVALID_ARGUMENT, () -> provisioningStub.getProvisioningPublicKey(getPublicKeyRequest));

    final SendProvisioningMessageRequest sendMessageRequest = SendProvisioningMessageRequest.newBuilder()
        .setAddress(provisioningAddress)
        .setMessage(provisioningMessage)
        .build();

    GrpcTestUtils.assertStatusException(Status.INVALID_ARGUMENT, () -> provisioningStub.sendProvisioningMessage(sendMessageRequest));

    assertStreamTimeout(provisioningEvents);
  }

  private void assertStreamTimeout(Iterator<ProvisioningSessionEvent> provisioningEvents) {
    final StatusRuntimeException statusClosedException = assertThrows(StatusRuntimeException.class, provisioningEvents::next);
    final ProvisioningSessionStreamClosed reason =
      GrpcTestUtils.assertStreamClosed(ProvisioningSessionStreamClosed.class, statusClosedException);
    assertEquals(ProvisioningSessionStreamClosed.ReasonCase.TIMEOUT, reason.getReasonCase());
  }

}
