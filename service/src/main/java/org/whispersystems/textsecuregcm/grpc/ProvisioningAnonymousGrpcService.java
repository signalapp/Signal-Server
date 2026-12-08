/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm.grpc;

import com.google.common.annotations.VisibleForTesting;
import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import io.grpc.StatusRuntimeException;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeoutException;
import org.signal.chat.provisioning.OpenProvisioningSessionRequest;
import org.signal.chat.provisioning.ProvisioningSessionEvent;
import org.signal.chat.provisioning.ProvisioningSessionStreamClosed;
import org.signal.chat.provisioning.SimpleProvisioningAnonymousGrpc;
import org.whispersystems.textsecuregcm.push.ProvisioningManager;
import org.whispersystems.textsecuregcm.storage.PubSubProtos;
import reactor.adapter.JdkFlowAdapter;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public class ProvisioningAnonymousGrpcService extends SimpleProvisioningAnonymousGrpc.ProvisioningAnonymousImplBase {

  private final ProvisioningManager provisioningManager;
  private final Duration streamTimeout;

  private final StatusRuntimeException TIMEOUT_RESPONSE = GrpcExceptions.streamClosed(
      ProvisioningSessionStreamClosed.newBuilder().setTimeout(Empty.getDefaultInstance()).build());

  public ProvisioningAnonymousGrpcService(final ProvisioningManager provisioningManager, final Duration streamTimeout) {
    this.provisioningManager = provisioningManager;
    this.streamTimeout = streamTimeout;
  }

  @Override
  public Flow.Publisher<ProvisioningSessionEvent> openProvisioningSession(final OpenProvisioningSessionRequest request) {
    final byte[] provisioningAddress = generateProvisioningAddress();
    final String provisioningAddressString = Base64.getEncoder().encodeToString(provisioningAddress);

    provisioningManager.storePublicKey(provisioningAddressString, request.getPublicKey().toByteArray());

    final CompletableFuture<ProvisioningSessionEvent> provisioningMessageFuture = new CompletableFuture<>();
    provisioningManager.addListener(provisioningAddressString, message -> {
      assert message.getType() == PubSubProtos.PubSubMessage.Type.DELIVER;
      provisioningMessageFuture.complete(
          ProvisioningSessionEvent.newBuilder().setMessage(message.getContent()).build());
    });

    return JdkFlowAdapter.publisherToFlowPublisher(
        Flux.using(() -> provisioningAddressString,
            _ -> Flux.concat(
                Mono.just(
                    ProvisioningSessionEvent.newBuilder()
                        .setAddress(ByteString.copyFrom(provisioningAddress))
                        .build()),
                Mono.fromFuture(provisioningMessageFuture)
                    .timeout(streamTimeout)
                    .onErrorMap(TimeoutException.class, _ -> TIMEOUT_RESPONSE)),
            provisioningManager::removeListener));
  }

  @VisibleForTesting
  public static byte[] generateProvisioningAddress() {
    final byte[] provisioningAddress = new byte[16];
    new SecureRandom().nextBytes(provisioningAddress);

    return provisioningAddress;
  }
}
