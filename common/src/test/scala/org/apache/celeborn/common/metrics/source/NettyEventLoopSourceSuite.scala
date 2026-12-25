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

package org.apache.celeborn.common.metrics.source

import java.util.concurrent.{CountDownLatch, TimeUnit}

import io.netty.channel.DefaultEventLoopGroup

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf

class NettyEventLoopSourceSuite extends CelebornFunSuite {

  private val label = Map("eventLoopGroup" -> "test")

  private def gaugeValue(source: NettyEventLoopSource, name: String): Any = {
    source
      .gauges()
      .find(g => g.name == name && g.labels.get("eventLoopGroup").contains("test"))
      .get
      .gauge
      .getValue
  }

  test("event loop gauges are disabled by default") {
    assert(!new CelebornConf().metricsNettyEventLoopEnabled)
    assert(
      new CelebornConf()
        .set(CelebornConf.METRICS_NETTY_EVENT_LOOP_ENABLED.key, "true")
        .metricsNettyEventLoopEnabled)
  }

  test("register gauges per event loop group") {
    val source = NettyEventLoopSource(new CelebornConf(), "worker")
    val group = new DefaultEventLoopGroup(1)
    val started = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    try {
      source.registerSource("test", group)
      Seq(
        "pending_task_count",
        "busy_event_loop_count",
        "max_pending_task_per_loop",
        "event_loop_count").foreach(name => assert(source.gaugeExists(name, label)))
      assert(gaugeValue(source, "event_loop_count") == 1)
      assert(gaugeValue(source, "pending_task_count") == 0)

      // Occupy the only loop so that the following tasks stay in its queue.
      group.execute(new Runnable {
        override def run(): Unit = {
          started.countDown()
          release.await()
        }
      })
      assert(started.await(10, TimeUnit.SECONDS))
      (1 to 3).foreach(_ =>
        group.execute(new Runnable {
          override def run(): Unit = ()
        }))

      assert(gaugeValue(source, "pending_task_count") == 3)
      assert(gaugeValue(source, "busy_event_loop_count") == 1)
      assert(gaugeValue(source, "max_pending_task_per_loop") == 3)
    } finally {
      release.countDown()
      group.shutdownGracefully(0, 0, TimeUnit.SECONDS)
    }

    source.unregisterSource("test")
    assert(!source.gaugeExists("pending_task_count", label))
  }

  test("registerSource without an initialized source is a no-op") {
    val group = new DefaultEventLoopGroup(1)
    try {
      NettyEventLoopSource.registerSource("uninitialized", group)
      NettyEventLoopSource.unregisterSource("uninitialized")
    } finally {
      group.shutdownGracefully(0, 0, TimeUnit.SECONDS)
    }
  }
}
