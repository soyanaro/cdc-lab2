
import json
import os
import threading
import time
import queue
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import uuid

NODE_ID = os.environ["NODE_ID"]
PEERS = os.environ["PEERS"].split(",")

lamport = 0

vc = {NODE_ID: 0}

for peer in PEERS:
    vc[peer.split(":")[0]] = 0

messages = []
received = set()

seen = {node: 0 for node in vc}
pending = {}

kv_store = {}
kv_counters = {}

balance = 1000
snapshots = {}
received_transfers = set()

peer_addresses = {
    peer.split(":")[0]: peer for peer in PEERS
}

lock = threading.Lock()

outboxes = {peer: queue.Queue() for peer in PEERS}
def start_snapshot(snapshot_id):
    snapshots[snapshot_id] = {
        "balance": balance,
        "in_flight": {
            node: [] for node in peer_addresses
        },
        "closed": set()
    }

    marker = {
        "kind": "marker",
        "id": snapshot_id,
        "from": NODE_ID
    }

    for peer in PEERS:
        outboxes[peer].put(marker)


def receive_marker(snapshot_id, sender):
    if snapshot_id not in snapshots:
        start_snapshot(snapshot_id)

    snapshots[snapshot_id]["closed"].add(sender)

def is_before(x, y):
    nodes = set(x) | set(y)

    return (
        all(x.get(n, 0) <= y.get(n, 0) for n in nodes)
        and
        any(x.get(n, 0) < y.get(n, 0) for n in nodes)
    )

def merge_version(key, version):
    versions = kv_store.get(key, [])

    for old in versions:
        if old["vc"] == version["vc"]:
            return

        if is_before(version["vc"], old["vc"]):
            return

    versions = [
        old for old in versions
        if not is_before(old["vc"], version["vc"])
    ]

    versions.append(version)
    kv_store[key] = versions



def can_deliver(message):
    for node, count in message["seen"].items():
        if seen.get(node, 0) < count:
            return False

    return True

def deliver(message):
    global lamport

    message_id = (message["from"], message["lamport"])

    lamport = max(lamport, message["lamport"]) + 1

    for node, counter in message["vc"].items():
        vc[node] = max(vc.get(node, 0), counter)

    vc[NODE_ID] += 1

    messages.append(message)
    received.add(message_id)

    sender = message["from"]
    seen[sender] = seen.get(sender, 0) + 1

def check_pending():
    while True:
        progress = False

        for message_id, message in list(pending.items()):
            if can_deliver(message):
                deliver(message)
                del pending[message_id]
                progress = True

        if not progress:
            break

def send_worker(peer):
    while True:
        message = outboxes[peer].get()

        while True:
            try:
                data = json.dumps(message).encode()

                endpoint = "/receive"

                if message.get("kind") == "kv":
                    endpoint = "/replicate"
                elif message.get("kind") == "transfer":
                    endpoint = "/receive_transfer"
                elif message.get("kind") == "marker":
                    endpoint = "/marker"

                req = urllib.request.Request(
                    f"http://{peer}{endpoint}",
                    data=data,
                    headers={"Content-Type": "application/json"},
                    method="POST"
                )

                with urllib.request.urlopen(req, timeout=1) as response:
                    response.read()

                break

            except OSError:
                time.sleep(0.2)

        outboxes[peer].task_done()


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def body(self):
        return json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or "{}")

    def do_GET(self):
        if self.path == "/health":
            return self.reply(200, {"node": NODE_ID})

        if self.path == "/log":
            with lock:
                result = list(messages)

            return self.reply(200, {"messages": result})

        if self.path.startswith("/kv/"):
            key = self.path[4:]

            with lock:
                versions = list(kv_store.get(key, []))

            return self.reply(200, {"versions": versions})
        
        if self.path == "/balance":
            with lock:
                result = balance

            return self.reply(200, {"balance": result})

        if self.path.startswith("/snapshot/"):
            snapshot_id = self.path.split("/")[2]

            with lock:
                snapshot = snapshots.get(snapshot_id)

                if snapshot is None:
                    return self.reply(404, {"error": "unknown snapshot"})

                result = {
                    "done": len(snapshot["closed"]) == len(PEERS),
                    "balance": snapshot["balance"],
                    "in_flight": {
                        node: list(amounts)
                        for node, amounts in snapshot["in_flight"].items()
                    }
                }

            return self.reply(200, result)
        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global lamport, balance

        if self.path == "/say":
            data = self.body()

            with lock:
                lamport += 1
                vc[NODE_ID] += 1

                message = {
                    "text": data["text"],
                    "from": NODE_ID,
                    "lamport": lamport,
                    "vc": vc.copy(),
                    "seen": seen.copy()
                }

                messages.append(message)
                received.add((NODE_ID, lamport))
                seen[NODE_ID] += 1

                for peer in PEERS:
                    outboxes[peer].put(message)

            return self.reply(200, {"ok": True})
        
        if self.path == "/receive":
            message = self.body()
            message_id = (message["from"], message["lamport"])

            with lock:
                if message_id not in received and message_id not in pending:
                    pending[message_id] = message
                    check_pending()

            return self.reply(200, {"ok": True})
        
        if self.path == "/replicate":
            data = self.body()

            with lock:
                merge_version(data["key"], data["version"])

            return self.reply(200, {"ok": True})

        if self.path == "/transfer":
            data = self.body()
            target = data["to"]
            amount = data["amount"]

            if target not in peer_addresses or amount <= 0:
                return self.reply(400, {"error": "invalid transfer"})

            with lock:
                balance -= amount

                transfer = {
                    "kind": "transfer",
                    "id": str(uuid.uuid4()),
                    "from": NODE_ID,
                    "amount": amount
                }

                outboxes[peer_addresses[target]].put(transfer)

            return self.reply(200, {"ok": True})

        if self.path == "/receive_transfer":
            data = self.body()

            with lock:
                if data["id"] not in received_transfers:
                    balance += data["amount"]
                    received_transfers.add(data["id"])

                    for snapshot in snapshots.values():
                        if data["from"] not in snapshot["closed"]:
                            snapshot["in_flight"][data["from"]].append(
                                data["amount"]
                            )

            return self.reply(200, {"ok": True})

        if self.path == "/snapshot":
            snapshot_id = str(uuid.uuid4())

            with lock:
                start_snapshot(snapshot_id)

            return self.reply(200, {"id": snapshot_id})

        if self.path == "/marker":
            data = self.body()

            with lock:
                receive_marker(data["id"], data["from"])

            return self.reply(200, {"ok": True})
        
        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
        if self.path.startswith("/kv/"):
            key = self.path[4:]
            data = self.body()

            with lock:
                context = data.get("context", {}).copy()

                counter = max(
                    context.get(NODE_ID, 0),
                    kv_counters.get(key, 0)
                ) + 1

                kv_counters[key] = counter
                context[NODE_ID] = counter

                version = {
                    "value": data["value"],
                    "vc": context
                }

                merge_version(key, version)

                message = {
                    "kind": "kv",
                    "key": key,
                    "version": version
                }

                for peer in PEERS:
                    outboxes[peer].put(message)

            return self.reply(200, {"ok": True})

        self.reply(404, {"error": "not implemented"})

    def log_message(self, *args):
        pass


for peer in PEERS:
    threading.Thread(
        target=send_worker,
        args=(peer,),
        daemon=True
    ).start()

ThreadingHTTPServer(("0.0.0.0", 8000), Handler).serve_forever()
