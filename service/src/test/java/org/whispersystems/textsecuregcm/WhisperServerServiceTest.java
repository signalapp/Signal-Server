/*
 * Copyright 2024 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */

package org.whispersystems.textsecuregcm;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import io.dropwizard.testing.ConfigOverride;
import io.dropwizard.testing.junit5.DropwizardAppExtension;
import io.dropwizard.testing.junit5.DropwizardExtensionsSupport;
import io.dropwizard.util.Resources;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.MetadataUtils;
import jakarta.ws.rs.client.Client;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.eclipse.jetty.client.BytesRequestContent;
import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.InputStreamRequestContent;
import org.eclipse.jetty.client.Request;
import org.eclipse.jetty.http.HttpHeader;
import org.eclipse.jetty.http2.client.HTTP2Client;
import org.eclipse.jetty.http2.client.transport.HttpClientTransportOverHTTP2;
import org.eclipse.jetty.io.ClientConnector;
import org.eclipse.jetty.websocket.api.Session;
import org.eclipse.jetty.websocket.api.StatusCode;
import org.eclipse.jetty.websocket.client.WebSocketClient;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.signal.chat.account.AccountsAnonymousGrpc;
import org.signal.chat.account.CheckAccountExistenceRequest;
import org.signal.chat.account.CheckAccountExistenceResponse;
import org.signal.chat.common.IdentityType;
import org.signal.chat.common.ServiceIdentifier;
import org.whispersystems.textsecuregcm.metrics.NoopAwsSdkMetricPublisher;
import org.whispersystems.textsecuregcm.storage.DynamoDbExtension;
import org.whispersystems.textsecuregcm.storage.DynamoDbExtensionSchema;
import org.whispersystems.textsecuregcm.tests.util.NetworkHelper;
import org.whispersystems.textsecuregcm.tests.util.TestWebsocketListener;
import org.whispersystems.textsecuregcm.util.AttributeValues;
import org.whispersystems.textsecuregcm.util.HeaderUtils;
import org.whispersystems.textsecuregcm.util.UUIDUtil;
import org.whispersystems.websocket.messages.WebSocketResponseMessage;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.DeleteItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemRequest;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;

@Timeout(value = 1, unit = TimeUnit.MINUTES, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
@ExtendWith(DropwizardExtensionsSupport.class)
class WhisperServerServiceTest {

  static {
    System.setProperty("secrets.bundle.filename",
        Resources.getResource("config/test-secrets-bundle.yml").getPath());
  }
  private static final int OMNIBUS_PORT = NetworkHelper.findAvailablePort();

  private static WebSocketClient webSocketClient;
  private static WebSocketClient h2WebSocketClient;

  private static final DropwizardAppExtension<WhisperServerConfiguration> EXTENSION = new DropwizardAppExtension<>(
      WhisperServerService.class, Resources.getResource("config/test.yml").getPath(),
      // Tables will be created by the local DynamoDbExtension
      ConfigOverride.config("dynamoDbClient.initTables", "false"),
      ConfigOverride.config("grpc.port", String.valueOf(OMNIBUS_PORT)));

  @RegisterExtension
  public static final DynamoDbExtension DYNAMO_DB_EXTENSION = new DynamoDbExtension(DynamoDbExtensionSchema.Tables.values());

  @AfterAll
  static void teardown() throws Exception {
    h2WebSocketClient.stop();
    webSocketClient.stop();
    System.clearProperty("secrets.bundle.filename");
  }

  @BeforeAll
  static void setUp() throws Exception {
    final ClientConnector clientConnector = new ClientConnector();
    final HTTP2Client http2Client = new HTTP2Client(clientConnector);
    final HttpClient httpClient = new HttpClient(new HttpClientTransportOverHTTP2(http2Client));
    h2WebSocketClient = new WebSocketClient(httpClient);
    webSocketClient = new WebSocketClient();
    webSocketClient.start();
    h2WebSocketClient.start();
  }

  @Test
  void start() {
    // make sure the service nominally starts and responds to health checks

    @SuppressWarnings("resource") Client client = EXTENSION.client();

    try (final Response ping = client.target(
            String.format("http://localhost:%d%s", EXTENSION.getAdminPort(), "/ping"))
        .request("application/json")
        .get()) {
      assertEquals(200, ping.getStatus());
    }


    try (final Response healthCheck = client.target(
            String.format("http://localhost:%d%s", EXTENSION.getLocalPort(), "/health-check"))
        .request("application/json")
        .get()) {
      assertEquals(200, healthCheck.getStatus());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void websocket(final boolean useH2) throws Exception {
    // test unauthenticated websocket
    final long start = System.currentTimeMillis();

    final TestWebsocketListener testWebsocketListener = new TestWebsocketListener();

    try(Session session = connectWebSocket(useH2, testWebsocketListener)) {
      final long sessionTimestamp = Long.parseLong(
          session.getUpgradeResponse().getHeader(HeaderUtils.TIMESTAMP_HEADER));
      assertTrue(sessionTimestamp >= start);

      final WebSocketResponseMessage keepAlive = testWebsocketListener.doGet("/v1/keepalive").join();
      assertEquals(200, keepAlive.getStatus());
      final long keepAliveTimestamp = Long.parseLong(
          keepAlive.getHeaders().get(HeaderUtils.TIMESTAMP_HEADER.toLowerCase()));
      assertTrue(keepAliveTimestamp >= start);

      final WebSocketResponseMessage whoami = testWebsocketListener.doGet("/v1/accounts/whoami").join();
      assertEquals(401, whoami.getStatus());
      final long whoamiTimestamp = Long.parseLong(whoami.getHeaders().get(HeaderUtils.TIMESTAMP_HEADER.toLowerCase()));
      assertTrue(whoamiTimestamp >= start);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void websocketMessageLimits(final boolean useH2) throws Exception {
    final int httpLimit =
        Math.toIntExact(EXTENSION.getConfiguration().getHttpConfiguration().maxRequestBodySize().toBytes());
    final int webSocketLimit = EXTENSION.getConfiguration().getWebSocketConfiguration().getMaxBinaryMessageSize();
    assertTrue(webSocketLimit < httpLimit, "this test is only valid if WebSocket limit is below HTTP");

    // Leave room for overhead
    final int messageSize = webSocketLimit - 1024;

    final TestWebsocketListener testWebsocketListener = new TestWebsocketListener();

    try (final Session ignored = connectWebSocket(useH2, testWebsocketListener)) {
      final List<CompletableFuture<WebSocketResponseMessage>> responseFutures = new ArrayList<>();
      for (int sent = 0; sent <= httpLimit * 2; sent += messageSize) {
        responseFutures.add(testWebsocketListener.sendRequest("/v1/call_quality_survey", "PUT",
            List.of("Content-Type: application/octet-stream"), Optional.of(new byte[messageSize])));
      }

      assertDoesNotThrow(() -> CompletableFuture.allOf(responseFutures.toArray(CompletableFuture[]::new))
              .orTimeout(5, TimeUnit.SECONDS).join(),
          "multiple websocket messages that exceed the HTTP request body limit should all succeed");

      responseFutures.forEach(responseFuture ->
          assertEquals(422, responseFuture.join().getStatus(), "websocket request should reach the controller"));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void websocketMessageTooLarge(final boolean useH2) throws Exception {
    final int webSocketLimit = EXTENSION.getConfiguration().getWebSocketConfiguration().getMaxBinaryMessageSize();

    final TestWebsocketListener testWebsocketListener = new TestWebsocketListener();

    try (final Session ignored = connectWebSocket(useH2, testWebsocketListener)) {
      testWebsocketListener.sendRequest("/v1/call_quality_survey", "PUT",
          List.of("Content-Type: application/octet-stream"), Optional.of(new byte[webSocketLimit + 1]));

      assertEquals(StatusCode.MESSAGE_TOO_LARGE,
          testWebsocketListener.closeFuture().orTimeout(5, TimeUnit.SECONDS).join(),
          "message over the websocket limit should close the session");
    }
  }

  private static Session connectWebSocket(final boolean useH2, final TestWebsocketListener listener) throws IOException {
    return (useH2 ? h2WebSocketClient : webSocketClient).connect(listener,
            URI.create("ws://localhost:%d/v1/websocket/".formatted(EXTENSION.getLocalPort())))
        .join();
  }

  @Test
  void rest() {
    // test unauthenticated rest
    final long start = System.currentTimeMillis();

    //noinspection resource
    try (final Response whoami = EXTENSION.client().target(
        "http://localhost:%d/v1/accounts/whoami".formatted(EXTENSION.getLocalPort())).request().get()) {
      assertEquals(401, whoami.getStatus());
      final List<Object> timestampValues = whoami.getHeaders().get(HeaderUtils.TIMESTAMP_HEADER.toLowerCase());
      assertEquals(1, timestampValues.size());
      final long whoamiTimestamp = Long.parseLong(timestampValues.getFirst().toString());
      assertTrue(whoamiTimestamp >= start);
    }

  }

  @Test
  void restRequestBodySizeLimit() throws Exception {
    final int limit = Math.toIntExact(EXTENSION.getConfiguration().getHttpConfiguration().maxRequestBodySize().toBytes());

    // These two APIs are simple (no auth, etc) examples that take byte[] and JSON
    final URI octetStreamApiUri =
        URI.create("http://localhost:%d/v1/call_quality_survey".formatted(EXTENSION.getLocalPort()));
    final URI jsonApiUri =
        URI.create("http://localhost:%d/v1/key-transparency/search".formatted(EXTENSION.getLocalPort()));

    final HttpClient httpClient = new HttpClient(new HttpClientTransportOverHTTP2(new HTTP2Client(new ClientConnector())));
    httpClient.start();

    try {
      assertEquals(422, send(httpClient, "PUT", octetStreamApiUri, MediaType.APPLICATION_OCTET_STREAM,
              new BytesRequestContent(new byte[1024])),
          "byte stream should reach controller and be rejected as syntactically invalid");

      assertEquals(413, send(httpClient, "PUT", octetStreamApiUri, MediaType.APPLICATION_OCTET_STREAM,
              new BytesRequestContent(new byte[limit + 1])),
          "request with content-length over the limit should be rejected as too large");

      assertEquals(413, send(httpClient, "PUT", octetStreamApiUri, MediaType.APPLICATION_OCTET_STREAM,
              withoutContentLength(new byte[limit + 1])),
          "request body (without content-length) should be rejected as too large");

      final String validSize = "2".repeat(10);
      assertEquals(422, send(httpClient, "POST", jsonApiUri, MediaType.APPLICATION_JSON,
              withoutContentLength("{\"e164\":\"+%s\"}".formatted(validSize).getBytes(StandardCharsets.UTF_8))),
          "small JSON body should reach the controller");

      final String oversized = "1".repeat(limit + 1);
      assertEquals(413, send(httpClient, "POST", jsonApiUri, MediaType.APPLICATION_JSON,
              withoutContentLength("{\"aci\":\"%s\"}".formatted(oversized).getBytes(StandardCharsets.UTF_8))),
          "Syntactically incorrect, and too large, should be rejected as too large");
    } finally {
      httpClient.stop();
    }
  }

  /// Sends body as a stream of unknown length, so no content-length is sent
  private static Request.Content withoutContentLength(final byte[] body) {
    return new InputStreamRequestContent(null, new ByteArrayInputStream(body), null);
  }

  private static int send(final HttpClient httpClient, final String method, final URI uri,
      final String contentType, final Request.Content content) throws Exception {

    final CompletableFuture<Integer> status = new CompletableFuture<>();

    httpClient.newRequest(uri)
        .method(method)
        .headers(headers -> headers.put(HttpHeader.CONTENT_TYPE, contentType))
        .body(content)
        .timeout(10, TimeUnit.SECONDS)
        .send(result -> {
          if (result.getResponse().getStatus() > 0) {
            status.complete(result.getResponse().getStatus());
          } else {
            status.completeExceptionally(result.getFailure());
          }
        });

    return status.get();
  }

  @Test
  void dynamoDb() {
    // confirm that local dynamodb nominally works

    final DynamoDbClient dynamoDbClient = getDynamoDbClient();

    final DynamoDbExtension.TableSchema numbers = DynamoDbExtensionSchema.Tables.NUMBERS;
    final AttributeValue numberAV = AttributeValues.s("+12125550001");

    final GetItemResponse notFoundResponse = dynamoDbClient.getItem(GetItemRequest.builder()
        .tableName(numbers.tableName())
        .key(Map.of(numbers.hashKeyName(), numberAV))
        .build());

    assertFalse(notFoundResponse.hasItem());

    dynamoDbClient.putItem(PutItemRequest.builder()
        .tableName(numbers.tableName())
        .item(Map.of(numbers.hashKeyName(), numberAV))
        .build());

    final GetItemResponse foundResponse = dynamoDbClient.getItem(GetItemRequest.builder()
        .tableName(numbers.tableName())
        .key(Map.of(numbers.hashKeyName(), numberAV))
        .build());

    assertTrue(foundResponse.hasItem());

    dynamoDbClient.deleteItem(DeleteItemRequest.builder()
        .tableName(numbers.tableName())
        .key(Map.of(numbers.hashKeyName(), numberAV))
        .build());
  }


  @Test
  void omnibusWebsocket() throws Exception {
    final HTTP2Client http2Client = new HTTP2Client(new ClientConnector());
    final WebSocketClient h2WebSocketClient =
        new WebSocketClient(new HttpClient(new HttpClientTransportOverHTTP2(http2Client)));
    h2WebSocketClient.start();

    final TestWebsocketListener testWebsocketListener = new TestWebsocketListener();
    final Session session = h2WebSocketClient.connect(testWebsocketListener,
            URI.create(String.format("ws://localhost:%d/v1/websocket/", OMNIBUS_PORT)))
        .join();
    final WebSocketResponseMessage keepAlive = testWebsocketListener.doGet("/v1/keepalive").join();
    assertEquals(200, keepAlive.getStatus());
    final WebSocketResponseMessage whoami = testWebsocketListener.doGet("/v1/accounts/whoami").join();
    assertEquals(401, whoami.getStatus());
    session.close();
    h2WebSocketClient.stop();
  }

  @Test
  void omnibusGrpc() throws Exception {
    final ManagedChannel channel = NettyChannelBuilder.forAddress("localhost", OMNIBUS_PORT)
        .usePlaintext()
        .build();

    final Metadata metadata = new Metadata();
    metadata.put(Metadata.Key.of("X-Forwarded-For", Metadata.ASCII_STRING_MARSHALLER), "127.0.0.1");

    final AccountsAnonymousGrpc.AccountsAnonymousBlockingStub stub = AccountsAnonymousGrpc
        .newBlockingStub(channel)
        .withInterceptors(MetadataUtils.newAttachHeadersInterceptor(metadata));
    final CheckAccountExistenceResponse response = stub.checkAccountExistence(
        CheckAccountExistenceRequest.newBuilder()
            .setServiceIdentifier(ServiceIdentifier.newBuilder()
                .setIdentityType(IdentityType.IDENTITY_TYPE_ACI)
                .setUuid(UUIDUtil.toByteString(UUID.randomUUID()))
                .build())
            .build());

    assertFalse(response.getAccountExists());

    final int limit = Math.toIntExact(EXTENSION.getConfiguration().getGrpc().maxInboundMessageSize().toBytes());
    final StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () ->
        stub.checkAccountExistence(CheckAccountExistenceRequest.newBuilder()
            .setUnknownFields(UnknownFieldSet.newBuilder()
                .addField(1000, UnknownFieldSet.Field.newBuilder()
                    .addLengthDelimited(ByteString.copyFrom(new byte[limit + 1]))
                    .build())
                .build())
            .build()));
    assertEquals(Status.Code.RESOURCE_EXHAUSTED, e.getStatus().getCode());

    channel.shutdownNow();
    channel.awaitTermination(1, TimeUnit.SECONDS);
  }

  private static DynamoDbClient getDynamoDbClient() {
    final AwsCredentialsProvider awsCredentialsProvider = EXTENSION.getConfiguration().getAwsCredentialsConfiguration()
        .build();

    return EXTENSION.getConfiguration().getDynamoDbClientConfiguration()
        .buildSyncClient(awsCredentialsProvider, new NoopAwsSdkMetricPublisher());
  }

}
