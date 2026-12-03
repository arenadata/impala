// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.impala.catalog.metastore;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.server.TThreadPoolServer;
import org.apache.thrift.transport.TServerSocket;
import org.apache.thrift.transport.TTransportException;

/**
 * A metastore thrift endpoint inside the test JVM. It speaks the binary protocol over
 * plain sockets, which is how the Hive client connects by default.
 */
public final class MetastoreThriftTestServer implements AutoCloseable {
  private final TServerSocket socket_;
  private final TThreadPoolServer server_;
  private final Thread thread_;

  private MetastoreThriftTestServer(ThriftHiveMetastore.Iface handler)
      throws TTransportException {
    socket_ = new TServerSocket(0);
    TBinaryProtocol.Factory protocol = new TBinaryProtocol.Factory();
    server_ = new TThreadPoolServer(new TThreadPoolServer.Args(socket_)
        .processor(new ThriftHiveMetastore.Processor<>(handler))
        .inputProtocolFactory(protocol)
        .outputProtocolFactory(protocol)
        .executorService(workers()));
    thread_ = new Thread(server_::serve, "metastore-thrift-test-server");
    thread_.setDaemon(true);
    thread_.start();
  }

  /**
   * The server threads are daemons: a connection a test leaves open blocks its worker
   * in a read forever and must not keep the test JVM alive.
   */
  private static ExecutorService workers() {
    return Executors.newCachedThreadPool(runnable -> {
      Thread thread = new Thread(runnable, "metastore-thrift-test-worker");
      thread.setDaemon(true);
      return thread;
    });
  }

  /** Serves the handler on a free port. */
  public static MetastoreThriftTestServer start(ThriftHiveMetastore.Iface handler)
      throws TTransportException {
    return new MetastoreThriftTestServer(handler);
  }

  /** The URI of the endpoint for hive.metastore.uris. */
  public String uri() {
    return "thrift://localhost:" + socket_.getServerSocket().getLocalPort();
  }

  @Override
  public void close() throws InterruptedException {
    server_.stop();
    thread_.join(TimeUnit.SECONDS.toMillis(10));
  }
}
