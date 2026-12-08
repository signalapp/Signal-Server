/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.grpc;

import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import java.util.Base64;
import java.util.Optional;
import org.signal.chat.errors.NotFound;
import org.signal.chat.provisioning.GetProvisioningPublicKeyRequest;
import org.signal.chat.provisioning.GetProvisioningPublicKeyResponse;
import org.signal.chat.provisioning.SendProvisioningMessageRequest;
import org.signal.chat.provisioning.SendProvisioningMessageResponse;
import org.signal.chat.provisioning.SimpleProvisioningGrpc;
import org.whispersystems.textsecuregcm.auth.grpc.AuthenticatedDevice;
import org.whispersystems.textsecuregcm.auth.grpc.AuthenticationUtil;
import org.whispersystems.textsecuregcm.controllers.RateLimitExceededException;
import org.whispersystems.textsecuregcm.limits.RateLimiters;
import org.whispersystems.textsecuregcm.push.ProvisioningManager;

public class ProvisioningGrpcService extends SimpleProvisioningGrpc.ProvisioningImplBase {

  private final ProvisioningManager provisioningManager;
  private final RateLimiters rateLimiters;

  private static final GetProvisioningPublicKeyResponse GET_KEY_NOT_FOUND_RESPONSE =
    GetProvisioningPublicKeyResponse.newBuilder().setNotFound(NotFound.getDefaultInstance()).build();
  private static final SendProvisioningMessageResponse SEND_MESSAGE_SUCCESS_RESPONSE =
    SendProvisioningMessageResponse.newBuilder().setSuccess(Empty.getDefaultInstance()).build();
  private static final SendProvisioningMessageResponse SEND_MESSAGE_NOT_FOUND_RESPONSE =
    SendProvisioningMessageResponse.newBuilder().setNotFound(NotFound.getDefaultInstance()).build();

  public ProvisioningGrpcService(final ProvisioningManager provisioningManager, final RateLimiters rateLimiters) {
    this.provisioningManager = provisioningManager;
    this.rateLimiters = rateLimiters;
  }

  @Override
  public GetProvisioningPublicKeyResponse getProvisioningPublicKey(final GetProvisioningPublicKeyRequest request) throws RateLimitExceededException {
    final AuthenticatedDevice authenticatedDevice = AuthenticationUtil.requireAuthenticatedPrimaryDevice();

    rateLimiters.getMessagesLimiter().validate(authenticatedDevice.accountIdentifier());

    final String provisioningAddressString = Base64.getEncoder().encodeToString(request.getAddress().toByteArray());
    final Optional<byte[]> maybePublicKey = provisioningManager.getPublicKey(provisioningAddressString);

    return maybePublicKey.map(
        publicKey -> GetProvisioningPublicKeyResponse.newBuilder().setPublicKey(ByteString.copyFrom(publicKey)).build())
        .orElse(GET_KEY_NOT_FOUND_RESPONSE);
  }

  @Override
  public SendProvisioningMessageResponse sendProvisioningMessage(SendProvisioningMessageRequest request) throws RateLimitExceededException {
    final AuthenticatedDevice authenticatedDevice = AuthenticationUtil.requireAuthenticatedPrimaryDevice();

    rateLimiters.getMessagesLimiter().validate(authenticatedDevice.accountIdentifier());

    final String provisioningAddressString = Base64.getEncoder().encodeToString(request.getAddress().toByteArray());

    return provisioningManager.sendProvisioningMessage(provisioningAddressString, request.getMessage().toByteArray())
      ? SEND_MESSAGE_SUCCESS_RESPONSE
      : SEND_MESSAGE_NOT_FOUND_RESPONSE;
  }
}
