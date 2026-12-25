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

import io.netty.channel.EventLoopGroup
import io.netty.util.concurrent.SingleThreadEventExecutor

import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.internal.Logging
import org.apache.celeborn.common.util.JavaUtils

/**
 * Gauges for the saturation of Netty event loops, following the registration pattern of
 * ThreadPoolSource (name-labeled gauges over a fixed set of executors).
 *
 * Netty event loops are not JDK thread pools, so ThreadPoolSource cannot cover them; each loop is
 * a SingleThreadEventExecutor whose task queue holds the on-loop work (channel-read wrapped
 * message handling included). A slow handler (e.g. write path blocked on a lock or on disk
 * flush) occupies its single loop thread, and subsequent submitted tasks - by proxy inbound
 * requests - queue behind it; the queue depth is therefore the earliest application-level signal
 * of port-level stall, earlier than socket receive-queue backlog which only builds up once the
 * loop stops draining the socket.
 *
 * Registered gauges per group (label: eventLoopGroup):
 *  - pending_task_count:        total queued tasks across the group's loops
 *  - busy_event_loop_count:     number of loops with a non-empty queue
 *  - max_pending_task_per_loop: deepest single-loop queue (hot-spot detector: total can look
 *                               small while one loop is saturated by connection imbalance)
 *  - event_loop_count:          number of loops in the group (static, for capacity reference)
 *
 * pendingTasks() is synchronized on the loop's task queue; these gauges are only sampled by the
 * periodic (minute-scale) metrics reporters, so the locking cost is negligible.
 */
class NettyEventLoopSource(conf: CelebornConf, role: String)
  extends AbstractSource(conf, role) with Logging {
  override val sourceName = "NettyEventLoop"

  private val registeredGroups =
    JavaUtils.newConcurrentHashMap[String, Array[SingleThreadEventExecutor]]()

  def registerSource(groupName: String, group: EventLoopGroup): Unit = {
    val loops = new java.util.ArrayList[SingleThreadEventExecutor]()
    val it = group.iterator()
    while (it.hasNext) {
      it.next() match {
        case stee: SingleThreadEventExecutor => loops.add(stee)
        case other =>
          logWarning(s"Skip non-single-thread executor in group $groupName: $other")
      }
    }
    val loopArray = loops.toArray(new Array[SingleThreadEventExecutor](0))
    registeredGroups.put(groupName, loopArray)
    val label = Map("eventLoopGroup" -> groupName)

    addGauge("pending_task_count", label)(() => loopArray.map(_.pendingTasks()).sum)
    addGauge("busy_event_loop_count", label)(() => loopArray.count(_.pendingTasks() > 0))
    addGauge("max_pending_task_per_loop", label)(() => loopArray.map(_.pendingTasks()).max)
    addGauge("event_loop_count", label)(() => loopArray.length)
  }

  def unregisterSource(groupName: String): Unit = {
    val label = Map("eventLoopGroup" -> groupName)
    removeGauge("pending_task_count", label)
    removeGauge("busy_event_loop_count", label)
    removeGauge("max_pending_task_per_loop", label)
    removeGauge("event_loop_count", label)
    registeredGroups.remove(groupName)
  }
}

object NettyEventLoopSource {
  private var nettyEventLoopSource: Option[NettyEventLoopSource] = None

  def apply(conf: CelebornConf, role: String): NettyEventLoopSource = {
    if (nettyEventLoopSource.isEmpty) {
      NettyEventLoopSource.synchronized {
        if (nettyEventLoopSource.isEmpty) {
          nettyEventLoopSource = Option(new NettyEventLoopSource(conf, role))
        }
      }
    }
    nettyEventLoopSource.get
  }

  def registerSource(groupName: String, group: EventLoopGroup): Unit = {
    nettyEventLoopSource.foreach(_.registerSource(groupName, group))
  }

  def unregisterSource(groupName: String): Unit = {
    nettyEventLoopSource.foreach(_.unregisterSource(groupName))
  }
}
