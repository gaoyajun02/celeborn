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

package org.apache.celeborn.common.network.server

import java.nio.ByteBuffer
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import scala.collection.JavaConverters._

import org.scalatest.funsuite.AnyFunSuite

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.network.TransportContext
import org.apache.celeborn.common.network.buffer.NioManagedBuffer
import org.apache.celeborn.common.network.client.{RpcResponseCallback, TransportClient}
import org.apache.celeborn.common.network.protocol.{PushData, PushMergedData, RequestMessage, RpcResponse}
import org.apache.celeborn.common.network.util.TransportConf
import org.apache.celeborn.common.protocol.TransportModuleConstants
import org.apache.celeborn.common.util.Utils

class TransportServerHandlerGroupSuite extends AnyFunSuite {

  private case class RoundTrip(
      server: TransportServer,
      rpcOnIoLoop: Boolean,
      rpcThread: String,
      pushOnIoLoop: Boolean,
      pushThread: String)

  private def runControlAndDataRoundTrip(module: String, conf: CelebornConf): RoundTrip = {
    val rpcOnIo = new AtomicReference[java.lang.Boolean]()
    val rpcThread = new AtomicReference[String]()
    val pushOnIo = new AtomicReference[java.lang.Boolean]()
    val pushThread = new AtomicReference[String]()

    val msgHandler = new BaseMessageHandler {
      override def receive(
          client: TransportClient,
          msg: RequestMessage,
          callback: RpcResponseCallback): Unit = {
        rpcOnIo.set(client.getChannel.eventLoop().inEventLoop())
        rpcThread.set(Thread.currentThread().getName)
        callback.onSuccess(ByteBuffer.wrap(Array[Byte](42)))
      }

      override def receive(client: TransportClient, msg: RequestMessage): Unit = msg match {
        case push: PushData =>
          pushOnIo.set(client.getChannel.eventLoop().inEventLoop())
          pushThread.set(Thread.currentThread().getName)
          client.getChannel.writeAndFlush(
            new RpcResponse(push.requestId, new NioManagedBuffer(ByteBuffer.wrap(Array[Byte](0)))))
        case _ =>
      }

      override def checkRegistered(): Boolean = true
    }

    val context = new TransportContext(new TransportConf(module, conf), msgHandler, false)
    val server = context.createServer()
    val clientFactory = context.createClientFactory()
    try {
      val client = clientFactory.createClient(Utils.localHostName(conf), server.getPort)
      try {
        val resp = client.sendRpcSync(ByteBuffer.wrap(Array[Byte](1, 2, 3)), 10000)
        assert(resp.get() === 42.toByte)

        val pushDone = new CountDownLatch(1)
        val pushErr = new AtomicReference[Throwable]()
        client.pushData(
          new PushData(
            0.toByte,
            "app-0",
            "0-0",
            new NioManagedBuffer(ByteBuffer.wrap(Array[Byte](1, 2, 3, 4)))),
          10000,
          new RpcResponseCallback {
            override def onSuccess(response: ByteBuffer): Unit = pushDone.countDown()
            override def onFailure(e: Throwable): Unit = {
              pushErr.set(e)
              pushDone.countDown()
            }
          })
        assert(pushDone.await(10, TimeUnit.SECONDS))
        assert(pushErr.get() === null)
      } finally {
        client.close()
      }
      RoundTrip(server, rpcOnIo.get(), rpcThread.get(), pushOnIo.get(), pushThread.get())
    } finally {
      clientFactory.close()
      context.close()
    }
  }

  private val pushModule = TransportModuleConstants.PUSH_MODULE
  private val replicateModule = TransportModuleConstants.REPLICATE_MODULE

  test("handler group is disabled by default") {
    val conf = new CelebornConf()
      .set(s"celeborn.$pushModule.io.serverThreads", "2")
      .set(s"celeborn.$replicateModule.io.serverThreads", "2")
    assert(!conf.workerPushHandlerEventLoopEnabled)
    assert(!conf.workerReplicateHandlerEventLoopEnabled)

    val pushRes = runControlAndDataRoundTrip(pushModule, conf)
    assert(pushRes.server.getHandlerGroup === null)
    assert(pushRes.rpcOnIoLoop && pushRes.rpcThread.startsWith("push-server-"))
    assert(pushRes.pushOnIoLoop && pushRes.pushThread.startsWith("push-server-"))
    pushRes.server.close()

    val replicateRes = runControlAndDataRoundTrip(replicateModule, conf)
    assert(replicateRes.pushOnIoLoop && replicateRes.pushThread.startsWith("replicate-server-"))
    replicateRes.server.close()
  }

  test(
    "enabled: push data runs on the dedicated handler group while control RPC stays on IO loop") {
    val conf = new CelebornConf()
      .set(s"celeborn.$pushModule.io.serverThreads", "2")
      .set(CelebornConf.WORKER_PUSH_HANDLER_EVENT_LOOP_ENABLED.key, "true")
      .set(CelebornConf.WORKER_PUSH_HANDLER_EVENT_LOOP_THREADS.key, "4")

    val res = runControlAndDataRoundTrip(pushModule, conf)
    assert(res.server.getHandlerGroup.iterator().asScala.size === 4)
    assert(res.rpcOnIoLoop && res.rpcThread.startsWith("push-server-"))
    assert(!res.pushOnIoLoop && res.pushThread.startsWith("push-data-handler-"))
    res.server.close()
    assert(res.server.getHandlerGroup === null)
  }

  test("enabled without thread count: handler group falls back to the IO thread count") {
    val conf = new CelebornConf()
      .set(s"celeborn.$replicateModule.io.serverThreads", "3")
      .set(CelebornConf.WORKER_REPLICATE_HANDLER_EVENT_LOOP_ENABLED.key, "true")

    val res = runControlAndDataRoundTrip(replicateModule, conf)
    assert(res.server.getHandlerGroup.iterator().asScala.size === 3)
    assert(!res.pushOnIoLoop && res.pushThread.startsWith("replicate-data-handler-"))
    res.server.close()
  }
}
