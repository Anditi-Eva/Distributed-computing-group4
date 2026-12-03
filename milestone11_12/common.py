"""Shared helpers: threaded XML-RPC server, RPC proxy with timeout, cluster config."""
import json
import os
import xmlrpc.client
from socketserver import ThreadingMixIn
from xmlrpc.server import SimpleXMLRPCServer

HERE = os.path.dirname(os.path.abspath(__file__))


class TServer(ThreadingMixIn, SimpleXMLRPCServer):
    """One thread per request, so concurrent clients are not serialised."""
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128


class TimeoutTransport(xmlrpc.client.Transport):
    def __init__(self, timeout):
        super().__init__()
        self._timeout = timeout

    def make_connection(self, host):
        conn = super().make_connection(host)
        conn.timeout = self._timeout
        return conn


def proxy(url, timeout=2.0):
    """Client stub: calling proxy(url).method(args) marshals, sends, unmarshals."""
    return xmlrpc.client.ServerProxy(url, transport=TimeoutTransport(timeout), allow_none=True)


def serve(port, funcs):
    server = TServer(('0.0.0.0', port), allow_none=True, logRequests=False)
    for f in funcs:
        server.register_function(f)
    server.serve_forever()


def load_cluster():
    path = os.environ.get('CLUSTER', os.path.join(HERE, 'cluster.json'))
    with open(path) as f:
        return json.load(f)


def port_of(url):
    return int(url.rsplit(':', 1)[1])
