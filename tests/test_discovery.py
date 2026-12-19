import socket
import time
import unittest
from unittest.mock import Mock, patch

import libtorrent as lt
import app


class Discovery(unittest.TestCase):
    def test_local_ids(self):
        session = Mock()
        session.save_state.return_value = {b"dht state": {b"node-id": [b"a"*24, b"b"*36, b"?"]}}
        app.Sampler(15).tick(session, 1)
        self.assertEqual([str(c.args[0]) for c in session.dht_live_nodes.call_args_list],
                         ["61"*20, "62"*20])

    def test_real_udp_traversal(self):
        # A private isolated responder is the only allowed test endpoint.
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as node:
            node.bind(("127.0.0.1", 0))
            node.settimeout(.03)
            session = lt.session(dict(enable_ip_notifier=False, enable_dht=True,
                enable_lsd=False, enable_upnp=False, enable_natpmp=False,
                dht_bootstrap_nodes="", listen_interfaces="127.0.0.1:0",
                alert_mask=0x7fffffff))
            session.add_dht_node(node.getsockname())
            sampler = app.Sampler(15)
            queries = []
            with patch.object(app, "discover") as found, patch.object(
                    app, "public_endpoint", side_effect=lambda *ep: ep if ep == node.getsockname() else None):
                for i in range(120):
                    try:
                        data, address = node.recvfrom(4096)
                    except socket.timeout:
                        pass
                    else:
                        pkt = lt.bdecode(data)
                        queries.append(pkt[b"q"])
                        node.sendto(lt.bencode({b"y": b"r", b"t": pkt[b"t"], b"r": {
                            b"id": b"q"*20, b"nodes": b"", b"interval": 120,
                            b"num": 1, b"samples": b"x"*20}}), address)
                    now = i * 2
                    for alert in session.pop_alerts():
                        sampler.receive(alert, now)
                    if found.called:
                        break
                    sampler.tick(session, now)
            self.assertIn(b"sample_infohashes", queries)
            found.assert_called_once_with("78"*20, 1)
