# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.


"""Observe rowset requests and responses on a Db2 JDBC test connection."""

from contextlib import closing, contextmanager
import select
import socket
import struct
from threading import Thread

from six.moves import socketserver


_OPEN_QUERY = 0x200C
_CONTINUE_QUERY = 0x2006
_QUERY_ROWSET_SIZE = 0x2156
_QUERY_DATA = 0x241B
_PROBE_COLUMN = b'probe_id'


def _ddm_objects(data):
  """Read the short DRDA objects used by the test query."""
  offset = 0
  while offset + 4 <= len(data):
    size, codepoint = struct.unpack_from('>HH', data, offset)
    if size < 4 or size & 0x8000 or offset + size > len(data):
      return
    yield codepoint, data[offset + 4:offset + size]
    offset += size


class _DrdaForwarder(socketserver.BaseRequestHandler):
  def handle(self):
    with closing(socket.create_connection(self.server.upstream, timeout=30)) as upstream:
      self._forward(upstream)

  def _forward(self, upstream):
    destinations = {self.request: upstream, upstream: self.request}
    buffers = {endpoint: bytearray() for endpoint in destinations}
    probing = False
    while True:
      ready, _, _ = select.select(list(destinations), [], [], 30)
      if not ready:
        return
      for source in ready:
        data = source.recv(65536)
        if not data:
          return
        from_client = source == self.request
        buffer = buffers[source]
        buffer.extend(data)
        while len(buffer) >= 6:
          size = struct.unpack_from('>H', buffer)[0]
          if size < 6 or size & 0x8000 or buffer[2] != 0xD0:
            # This probe only decodes short, unencrypted DRDA messages.
            del buffer[:]
            break
          if len(buffer) < size:
            break
          for codepoint, payload in _ddm_objects(buffer[6:size]):
            if from_client and _PROBE_COLUMN in payload:
              probing = True
            if probing:
              self._record(codepoint, payload, from_client)
          del buffer[:size]
        destinations[source].sendall(data)

  def _record(self, codepoint, payload, from_client):
    if from_client and codepoint in (_OPEN_QUERY, _CONTINUE_QUERY):
      for parameter, value in _ddm_objects(payload):
        if parameter == _QUERY_ROWSET_SIZE:
          self.server.requested.append(struct.unpack('>I', value)[0])
    elif not from_client and codepoint == _QUERY_DATA:
      # Each row of the probe has one non-null INTEGER preceded by a two-byte header.
      assert len(payload) % 6 == 0 and all(payload[offset:offset + 2] == b'\xff\x00'
          for offset in range(0, len(payload), 6)), 'Unexpected Db2 probe row format'
      self.server.received.append(len(payload) // 6)


class _DrdaProxy(socketserver.ThreadingTCPServer):
  daemon_threads = True

  def __init__(self, host, port):
    self.upstream = (host, port)
    self.requested = []
    self.received = []
    socketserver.ThreadingTCPServer.__init__(self, ('127.0.0.1', 0), _DrdaForwarder)


@contextmanager
def db2_fetch_probe(host, port):
  """Forward the probe and record only the requested and returned row counts."""
  proxy = _DrdaProxy(host, port)
  try:
    thread = Thread(target=proxy.serve_forever)
    thread.daemon = True
    thread.start()
    try:
      yield proxy
    finally:
      proxy.shutdown()
      thread.join()
  finally:
    proxy.server_close()
