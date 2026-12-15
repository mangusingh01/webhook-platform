"""Local demo only: configurable customers, signature verification, receiver deduplication."""
import hashlib, hmac, json, threading, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

customers = {}
lock = threading.Lock()

class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_): pass
    def reply(self, status, value):
        body = json.dumps(value).encode()
        try:
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError): pass
    def do_GET(self):
        if self.path != '/stats': return self.reply(404, {})
        with lock:
            result = {k: {field: value for field, value in v.items() if field != 'secret'} for k, v in customers.items()}
            self.reply(200, result)
    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get('Content-Length', 0)))
        if self.path == '/configure':
            data = json.loads(raw)
            with lock:
                name = data['name']
                if name not in customers:
                    customers[name] = dict(secret=data['secret'], mode=data['mode'], arrivals=[], successes={}, effects=0, invalid=0)
                else:
                    customers[name]['mode'] = data['mode']
                    if 'secret' in data: customers[name]['secret'] = data['secret']
            return self.reply(200, {})
        name = self.path.removeprefix('/hook/')
        with lock:
            c = customers.get(name)
            if c is None: return self.reply(404, {})
            event = self.headers.get('Webhook-Id', '')
            stamp = self.headers.get('Webhook-Timestamp', '0')
            message = (stamp + '.' + event + '.').encode() + raw
            expected = hmac.new(c['secret'].encode(), message, hashlib.sha256).hexdigest()
            signatures = self.headers.get('Webhook-Signature', '').split(',')
            valid = any(hmac.compare_digest('v1=' + expected, s) for s in signatures)
            try: valid = valid and abs(time.time() - int(stamp)) <= 300
            except ValueError: valid = False
            if not valid:
                c['invalid'] += 1
                return self.reply(401, {})
            mode = c['mode']
            c['arrivals'].append(dict(event=event, at=time.time(), mode=mode))
        if mode == 'slow':
            time.sleep(3)
            return self.reply(503, {})
        if mode == 'failing': return self.reply(503, {})
        # In production this deduplication insert and the business effect MUST share
        # a durable database transaction. This in-memory example is demo-only.
        with lock:
            if event not in c['successes']:
                c['effects'] += 1
                c['successes'][event] = time.time()
        self.reply(200, {})

if __name__ == '__main__':
    print('Demo receivers listening on :9090', flush=True)
    ThreadingHTTPServer(('0.0.0.0', 9090), Handler).serve_forever()
