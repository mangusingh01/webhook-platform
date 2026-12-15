"""Reproducible smoke benchmark; standard library only. Does not claim capacity."""
import argparse, concurrent.futures, json, math, os, platform, time, uuid
from urllib.request import Request, urlopen

p = argparse.ArgumentParser()
p.add_argument('--api', default='http://localhost:8080')
p.add_argument('--receiver', default='http://localhost:9090')
p.add_argument('--target', default='http://receivers:9090')
p.add_argument('--healthy', type=int, default=60)
p.add_argument('--backlog', type=int, default=120)
p.add_argument('--output', default='work/benchmark.json')
a = p.parse_args()

def request(base, path, data=None, key=None):
    headers = {'Content-Type': 'application/json', 'X-Api-Key': os.environ.get('ADMIN_KEY', 'local-development-key')}
    if key: headers['Idempotency-Key'] = key
    req = Request(base + path, data=None if data is None else json.dumps(data).encode(), headers=headers)
    with urlopen(req, timeout=15) as response: return json.load(response)

def pct95(values): return sorted(values)[max(0, math.ceil(len(values) * .95) - 1)]
def phase(mixed):
    prefix = uuid.uuid4().hex[:8]
    modes = ['healthy', 'failing', 'slow'] if mixed else ['healthy']
    tenants, submissions = {}, {}
    for mode in modes:
        name = prefix + '-' + mode
        c = request(a.api, '/v1/customers', dict(name=name, endpoint=a.target + '/hook/' + name, ratePerSecond=100))
        tenants[mode] = dict(id=c['id'], name=name)
        request(a.receiver, '/configure', dict(name=name, secret=c['secret'], mode=mode))
    def submit(item):
        mode, i = item
        started = time.time()
        accepted = request(a.api, '/v1/customers/' + tenants[mode]['id'] + '/events', dict(sequence=i, data='x' * 256), prefix + '-' + mode + '-' + str(i))
        return accepted['eventId'], started, mode
    # Round-robin admission prevents the client from artificially starving healthy traffic.
    jobs = [(mode, i) for i in range(max(a.healthy, a.backlog) if mixed else a.healthy)
            for mode in modes if i < (a.healthy if mode == 'healthy' else a.backlog)]
    start = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        for event, started, mode in pool.map(submit, jobs): submissions[event] = (started, mode)
    accept_seconds = time.monotonic() - start
    if mixed:
        time.sleep(5)
        before = request(a.receiver, '/stats')
        healthy_before_recovery = len(before[tenants['healthy']['name']]['successes'])
        recovered_at = time.monotonic()
        for mode in ['failing', 'slow']:
            request(a.receiver, '/configure', dict(name=tenants[mode]['name'], mode='healthy'))
    else:
        recovered_at = None
        healthy_before_recovery = None
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        stats = request(a.receiver, '/stats')
        if sum(len(stats[t['name']]['successes']) for t in tenants.values()) == len(jobs): break
        time.sleep(.1)
    else: raise RuntimeError('Backlog did not drain within 90 seconds; inspect failed events')
    drain_seconds = time.monotonic() - recovered_at if mixed else None
    results = {}
    for mode, t in tenants.items():
        s = stats[t['name']]
        latencies = [1000 * (at - submissions[event][0]) for event, at in s['successes'].items()]
        results[mode] = dict(events=len(latencies), p95_delivery_ms=pct95(latencies),
            received_attempts=len(s['arrivals']), duplicate_attempts=len(s['arrivals'])-len({x['event'] for x in s['arrivals']}),
            unique_business_effects=s['effects'], invalid_signatures=s['invalid'])
        assert s['invalid'] == 0
        assert s['effects'] == len(latencies)
    # Wait for sender acknowledgement too: receiver success precedes the commit.
    deadline = time.monotonic() + 10
    while True:
        outstanding = []
        for t in tenants.values():
            for state in ['PENDING', 'IN_FLIGHT', 'FAILED']:
                outstanding += request(a.api, '/v1/customers/' + t['id'] + '/events?state=' + state)
        if not outstanding: break
        if time.monotonic() > deadline: raise RuntimeError('Receiver succeeded but sender has outstanding deliveries')
        time.sleep(.1)
    return dict(accepted=len(jobs), acceptance_seconds=accept_seconds, acceptance_events_per_second=len(jobs)/accept_seconds,
                recovery_seconds=drain_seconds, healthy_delivered_before_recovery=healthy_before_recovery, customers=results)

baseline = phase(False)
mixed = phase(True)
result = dict(measured_at=time.strftime('%Y-%m-%dT%H:%M:%S%z'), client_platform=platform.platform(),
              client_cpu_count=os.cpu_count(), payload_data_bytes=256, admission_threads=8,
              baseline=baseline, mixed=mixed,
              healthy_p95_impact_ratio=mixed['customers']['healthy']['p95_delivery_ms']/baseline['customers']['healthy']['p95_delivery_ms'],
              definitions=dict(latency='client POST start to receiver first successful processing; includes acceptance and queue time',
                  recovery='time from issuing receiver recovery until all unique effects observed (100 ms polling)',
                  duplicates='receiver requests beyond first per event, including failed retries; not duplicate business effects'))
os.makedirs(os.path.dirname(a.output) or '.', exist_ok=True)
with open(a.output, 'w') as out: json.dump(result, out, indent=2)
print(json.dumps(result, indent=2))
