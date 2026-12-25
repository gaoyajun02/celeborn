/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.celeborn.common.network.server;

import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.celeborn.common.network.protocol.PushData;
import org.apache.celeborn.common.network.protocol.PushMergedData;
import org.apache.celeborn.common.network.protocol.RequestMessage;
import org.apache.celeborn.common.network.util.NettyUtils;

/**
 * Handles {@link PushData} and {@link PushMergedData} requests, in the same way as {@link
 * TransportChannelHandler}, but can be bound to a dedicated {@link io.netty.util.concurrent.
 * EventExecutorGroup} so that the data-plane push handling does not run on the IO EventLoop. All
 * other messages are forwarded to the next inbound handler.
 */
public class PushDataRequestHandler extends ChannelInboundHandlerAdapter {
  private static final Logger logger = LoggerFactory.getLogger(PushDataRequestHandler.class);

  private final TransportRequestHandler requestHandler;

  public PushDataRequestHandler(TransportRequestHandler requestHandler) {
    this.requestHandler = requestHandler;
  }

  @Override
  public void channelRead(ChannelHandlerContext ctx, Object request) throws Exception {
    if (request instanceof PushData || request instanceof PushMergedData) {
      requestHandler.handle((RequestMessage) request);
    } else {
      ctx.fireChannelRead(request);
    }
  }

  @Override
  public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) throws Exception {
    logger.warn(
        "Exception in PushDataRequestHandler for connection from {}",
        NettyUtils.getRemoteAddress(ctx.channel()),
        cause);
    requestHandler.exceptionCaught(cause);
    ctx.close();
  }
}
