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

package org.apache.celeborn.common.network

import org.apache.celeborn.CelebornFunSuite
import org.apache.celeborn.common.CelebornConf
import org.apache.celeborn.common.network.client.TransportClient
import org.apache.celeborn.common.network.protocol.RequestMessage
import org.apache.celeborn.common.network.server.BaseMessageHandler
import org.apache.celeborn.common.network.util.TransportConf
import org.apache.celeborn.common.protocol.TransportModuleConstants

class TransportEventLoopGroupSuite extends CelebornFunSuite {

  test("server and client factory expose their worker event loop groups") {
    val msgHandler = new BaseMessageHandler {
      override def receive(client: TransportClient, msg: RequestMessage): Unit = ()
    }
    val context = new TransportContext(
      new TransportConf(TransportModuleConstants.PUSH_MODULE, new CelebornConf()),
      msgHandler,
      false)
    val server = context.createServer()
    try {
      assert(server.getChildGroup != null)
      val clientFactory = context.createClientFactory()
      try {
        assert(clientFactory.getWorkerGroup != null)
      } finally {
        clientFactory.close()
      }
    } finally {
      server.close()
      context.close()
    }
  }
}
