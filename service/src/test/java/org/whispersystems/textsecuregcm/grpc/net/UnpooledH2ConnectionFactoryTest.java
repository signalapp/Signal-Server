/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package org.whispersystems.textsecuregcm.grpc.net;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.group.ChannelGroup;
import io.netty.channel.group.DefaultChannelGroup;
import io.netty.channel.nio.NioIoHandler;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http2.Http2FrameCodecBuilder;
import io.netty.handler.codec.http2.Http2MultiplexHandler;
import io.netty.util.concurrent.GlobalEventExecutor;
import io.netty.util.test.LeakPresenceExtension;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.extension.ExtendWith;
import org.whispersystems.textsecuregcm.tests.util.NetworkHelper;

@ExtendWith(LeakPresenceExtension.class)
class UnpooledH2ConnectionFactoryTest {

  private static EventLoopGroup backendEventLoopGroup;
  private static EventLoopGroup callerEventLoopGroup;

  private InetSocketAddress backendAddress;
  private Channel backendServer;
  private ChannelGroup allBackendConnections;
  private PooledH2ConnectionFactory factory;

  @BeforeAll
  static void setUpBeforeAll() {
    backendEventLoopGroup = new MultiThreadIoEventLoopGroup(NioIoHandler.newFactory());
    callerEventLoopGroup = new MultiThreadIoEventLoopGroup(2, NioIoHandler.newFactory());
  }

  @BeforeEach
  void setUp() {
    backendAddress = new InetSocketAddress(InetAddress.getLoopbackAddress(), NetworkHelper.findAvailablePort());
    allBackendConnections = new DefaultChannelGroup(GlobalEventExecutor.INSTANCE);
    startBackend();
    factory = new PooledH2ConnectionFactory(backendAddress, backendEventLoopGroup, Duration.ofDays(1));
  }

  @AfterEach
  void tearDown() {
    backendServer.close().syncUninterruptibly();
    allBackendConnections.close().syncUninterruptibly();
  }

  @AfterAll
  static void tearDownAfterAll() throws InterruptedException {
    backendEventLoopGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
    callerEventLoopGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS).sync();
  }

  @Test
  @DisabledOnOs(value = OS.MAC, disabledReason = "macOS doesn't support multiple local addresses")
  void localSocketsUseMultipleBindAddresses() throws Exception {
    final EventLoop eventLoop = callerEventLoopGroup.next();
    for (int i = 0; i < 100; i++) {
      final SocketChannel connection = (SocketChannel) getConnection(eventLoop).channel();
      final InetAddress localAddress = connection.localAddress().getAddress();
      assertTrue(localAddress.isLoopbackAddress());
      if (!localAddress.equals(InetAddress.getLoopbackAddress())) {
        return;
      }
    }

    fail("did not randomly pick a non-127.0.0.1 local address after 100 attempts");
  }

  private void startBackend() {
    backendServer = new ServerBootstrap()
        .group(backendEventLoopGroup)
        .channel(NioServerSocketChannel.class)
        .childHandler(new ChannelInitializer<>() {
          @Override
          protected void initChannel(final Channel ch) {
            ch.pipeline().addLast(Http2FrameCodecBuilder.forServer().build());
            ch.pipeline().addLast(new Http2MultiplexHandler(new ChannelInboundHandlerAdapter()));
            allBackendConnections.add(ch);
          }
        })
        .bind(backendAddress)
        .syncUninterruptibly()
        .channel();
  }

  /// Get a connection from the factory on `callerEventLoop`, waiting for it to finish connecting
  private ChannelFuture getConnection(final EventLoop callerEventLoop) throws Exception {
    return callerEventLoop.submit(() -> factory.getConnectionChannelFuture(callerEventLoop)).get().await();
  }

}
