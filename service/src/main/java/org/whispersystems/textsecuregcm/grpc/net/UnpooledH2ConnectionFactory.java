/*
 * Copyright 2026 Signal Messenger, LLC
 * SPDX-License-Identifier: AGPL-3.0-only
 */
package org.whispersystems.textsecuregcm.grpc.net;

import static org.whispersystems.textsecuregcm.metrics.MetricsUtil.name;

import com.google.common.collect.ImmutableSet;
import com.google.common.net.InetAddresses;

import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.Timer;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoop;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.local.LocalAddress;
import io.netty.channel.local.LocalChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http2.Http2FrameCodecBuilder;
import io.netty.handler.codec.http2.Http2MultiplexHandler;
import io.netty.handler.codec.http2.Http2Settings;
import io.netty.util.concurrent.EventExecutor;
import java.net.Inet4Address;
import java.net.InetSocketAddress;
import java.net.SocketAddress;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import javax.annotation.Nullable;
import org.apache.commons.lang3.SystemUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class UnpooledH2ConnectionFactory implements H2ConnectionFactory {
  private static final Logger logger = LoggerFactory.getLogger(UnpooledH2ConnectionFactory.class);

  private static final OmnibusExceptionHandler BACKEND_CONNECTION_EXCEPTION_HANDLER =
      new OmnibusExceptionHandler("backend-connection", List.of());
  private static final String BACKEND_CONNECT_TIMER_NAME = name(UnpooledH2ConnectionFactory.class,
      "backendConnectDuration");
  private static final String BACKEND_TAG = "backend";


  private final SocketAddress targetAddress;
  private final Class<? extends Channel> channelClass;
  private final EventLoopGroup eventLoopGroup;
  private final Set<EventExecutor> eventLoops;
  @Nullable
  private final ChannelHandler connectionHandler;

  public UnpooledH2ConnectionFactory(final SocketAddress targetAddress, final EventLoopGroup eventLoopGroup) {
    this(targetAddress, eventLoopGroup, null);
  }

  UnpooledH2ConnectionFactory(
      final SocketAddress targetAddress,
      final EventLoopGroup eventLoopGroup,
      @Nullable final ChannelHandler connectionHandler) {
    this.targetAddress = targetAddress;
    this.channelClass = targetAddress instanceof LocalAddress ? LocalChannel.class : NioSocketChannel.class;
    this.eventLoopGroup = eventLoopGroup;
    this.eventLoops = ImmutableSet.copyOf(eventLoopGroup);
    this.connectionHandler = connectionHandler;
  }

  @Override
  public ChannelFuture getConnectionChannelFuture(final EventLoop callerEventLoop) {
    // Make a new H2 connection to the target backend
    final Timer.Sample connectSample = Timer.start();

    final Bootstrap bootstrap = new Bootstrap()
        // If the caller is already on one of our event loops, connect on that loop so this connection runs on the
        // caller's thread
        .group(eventLoops.contains(callerEventLoop) ? callerEventLoop : eventLoopGroup)
        .channel(channelClass)
        .handler(new ChannelInitializer<>() {
          @Override
          protected void initChannel(final Channel ch) {
            ch.pipeline()
                .addLast(Http2FrameCodecBuilder.forClient().initialSettings(Http2Settings.defaultSettings()).build());
            // Http2MultiplexHandler takes handler that is added to new inbound streams. A client Http2MultiplexHandler
            // like we're defining here should never receive an inbound H2 stream so we can just pass a noop handler
            ch.pipeline().addLast(new Http2MultiplexHandler(new NoopInboundStreamHandler()));
            if (connectionHandler != null) {
              ch.pipeline().addLast(connectionHandler);
            }
            ch.pipeline().addLast(BACKEND_CONNECTION_EXCEPTION_HANDLER);
          }
    });

    // When connecting to localhost, the limiting factor on how many connections we can sustain is often ephemeral port
    // space. Using a random loopback address for our source address increases the effective number of ephemeral ports
    // we can use by a factor of 16Mi, which at the time of this writing (late 2026) should be more than most machines
    // are likely to be able to sustain anyway.
    if (targetAddress instanceof InetSocketAddress inetTargetAddress &&
        inetTargetAddress.getAddress() instanceof Inet4Address inet4TargetAddress &&
        inet4TargetAddress.isLoopbackAddress()) {

      bootstrap.localAddress(chooseLocalAddress(0));
    }

    return bootstrap
        .connect(targetAddress)
        .addListener((ChannelFuture connectFuture) ->
          connectSample.stop(Timer.builder(BACKEND_CONNECT_TIMER_NAME)
              .tag(BACKEND_TAG, targetAddress.toString())
              .tag("outcome", connectFuture.isSuccess() ? "success" : "failure")
              .register(Metrics.globalRegistry)));
  }

  @SuppressWarnings("SameParameterValue")
  private static InetSocketAddress chooseLocalAddress(final int port) {
    // By default, the only local address available under macOS is 127.0.0.1
    if (SystemUtils.IS_OS_MAC) {
      return new InetSocketAddress(InetAddresses.forString("127.0.0.1"), port);
    }

    // Choose a random address in the 127.0.0.0/8 range
    return new InetSocketAddress(InetAddresses.fromInteger(ThreadLocalRandom.current().nextInt(0x7f000001, 0x7fffffff)), port);
  }

  @Override
  public void release(final Channel connection) {
    // Each connection only ever carries one stream
    connection.close();
  }

  @Override
  public SocketAddress address() {
    return targetAddress;
  }

  private static class NoopInboundStreamHandler extends ChannelInboundHandlerAdapter {
    @Override
    public void channelRegistered(final ChannelHandlerContext ctx) {
      logger.error("Inbound stream handler was registered when no inbound streams expected");
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
      logger.error("Received unexpected message: {} on inbound stream from backend", msg);
      super.channelRead(ctx, msg);
    }
  }
}
