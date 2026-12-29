
import json
import os
import threading
import time
import queue
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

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

lock = threading.Lock()

outboxes = {peer: queue.Queue() for peer in PEERS}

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

                req = urllib.request.Request(
                    f"http://{peer}/receive",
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

        self.reply(404, {"error": "not implemented"})

    def do_POST(self):
        global lamport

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

        self.reply(404, {"error": "not implemented"})

    def do_PUT(self):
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
