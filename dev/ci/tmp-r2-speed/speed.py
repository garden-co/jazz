"""Temporary: compares read times of the compile cache's S3 bucket with an R2 test bucket.

Reads real cache objects from S3 (read-only role) and random data of the same sizes from R2.
Never merged. Prints times and status codes only.
"""
import base64, concurrent.futures as cf, datetime, hashlib, hmac, http.client, json, os, random
import statistics, sys, threading, time, urllib.parse, xml.etree.ElementTree as ET

BUDGET = float(os.environ.get("BUDGET_SECONDS", "270"))
COUNT = int(os.environ.get("COUNT", "1000"))
MAX_TOTAL = 600 * 10**6
START = time.monotonic()
left = lambda: BUDGET - (time.monotonic() - START)
sha = lambda b: hashlib.sha256(b).hexdigest()
mac = lambda k, s: hmac.new(k, s.encode(), hashlib.sha256).digest()


class Store:
    def __init__(self, name, host, bucket, region, key, secret, token=None, port=None):
        self.name, self.host, self.bucket, self.region = name, host, bucket, region
        self.key, self.secret, self.token, self.port = key, secret, token, port
        self.local = threading.local()

    def headers(self, method, path, query, body, now=None):
        now = now or datetime.datetime.now(datetime.timezone.utc)
        amz, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
        h = {"host": self.host, "x-amz-content-sha256": sha(body), "x-amz-date": amz}
        if self.token:
            h["x-amz-security-token"] = self.token
        names = ";".join(sorted(h))
        canonical = "\n".join(
            [method, path, query, "".join(f"{k}:{h[k]}\n" for k in sorted(h)), names, sha(body)]
        )
        scope = f"{day}/{self.region}/s3/aws4_request"
        k = ("AWS4" + self.secret).encode()
        for part in (day, self.region, "s3", "aws4_request"):
            k = mac(k, part)
        text = f"AWS4-HMAC-SHA256\n{amz}\n{scope}\n{sha(canonical.encode())}"
        signature = hmac.new(k, text.encode(), hashlib.sha256).hexdigest()
        h["authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={self.key}/{scope}, SignedHeaders={names}, Signature={signature}"
        )
        return h

    def request(self, method, key="", params=None, body=b""):
        path = "/" + self.bucket + ("/" + urllib.parse.quote(key) if key else "")
        query = "&".join(
            f"{urllib.parse.quote(k, safe='')}={urllib.parse.quote(v, safe='')}"
            for k, v in sorted((params or {}).items())
        )
        conn = getattr(self.local, "conn", None)
        if conn is None:
            cls = http.client.HTTPConnection if self.port else http.client.HTTPSConnection
            conn = self.local.conn = cls(self.host, self.port, timeout=30)
        try:
            conn.request(method, path + ("?" + query if query else ""), body or None,
                         self.headers(method, path, query, body))
            r = conn.getresponse()
            return r.status, r.read()
        except Exception:
            conn.close()
            self.local.conn = None
            raise


def error_code(body):
    try:
        return ET.fromstring(body).findtext("Code")
    except ET.ParseError:
        return "-"


def sample(s3, prefix):
    """Objects from random places in the cache: keys are hashes, so this is a fair sample."""
    ns, found = "{http://s3.amazonaws.com/doc/2006-03-01/}", {}
    rng = random.Random(int(os.environ.get("SEED", "1")))
    while len(found) < COUNT * 3 // 2:
        a = f"{rng.randrange(4096):03x}"
        after = f"{prefix}/{a[0]}/{a[1]}/{a[2]}/"
        status, body = s3.request("GET", params={
            "list-type": "2", "prefix": prefix + "/", "start-after": after, "max-keys": "100"})
        if status != 200:
            sys.exit(f"listing S3: {status} {error_code(body)}")
        for c in ET.fromstring(body).iter(ns + "Contents"):
            found[c.findtext(ns + "Key")] = int(c.findtext(ns + "Size"))
    # Jobs read about 0.4 to 1 MB per file on average; the bucket also holds rare large files.
    # Leave out the largest until COUNT files fit in MAX_TOTAL.
    pool = [(k, s) for k, s in found.items() if s]
    for cap in (64, 32, 16, 8, 6, 5, 4, 3, 2.5, 2, 1.5, 1):
        items = [x for x in pool if x[1] <= cap * 1e6][:COUNT]
        if sum(s for _, s in items) <= MAX_TOTAL:
            break
    print(f"{len(pool)} sampled, average {sum(s for _, s in pool) / len(pool) / 1e6:.2f} MB; kept those up to {cap} MB")
    return items


def reread(r2, prefix):
    """R2 only: the previous run's files again, to see whether reads slow down after a pause."""
    status, body = r2.request("GET", params={"list-type": "2", "prefix": prefix + "/", "max-keys": "1000"})
    ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
    items = [(c.findtext(ns + "Key"), int(c.findtext(ns + "Size"))) for c in ET.fromstring(body).iter(ns + "Contents")]
    items = [x for x in items if not x[0].endswith("/probe")]
    for n in (1, 2):
        wall, times = read_all(r2, items, 8)
        print(f"previous files again, pass {n}: {len(items)} files, {wall * 1000 / len(items):.1f} s per 1,000,"
              f" median {statistics.median(times) * 1e3:.0f} ms")


def read_all(store, items, workers):
    def one(item):
        t = time.perf_counter()
        status, body = store.request("GET", item[0])
        if status != 200 or len(body) != item[1]:
            raise SystemExit(f"{store.name}: read gave {status} {error_code(body) if status != 200 else len(body)}")
        return time.perf_counter() - t

    begin = time.perf_counter()
    with cf.ThreadPoolExecutor(workers) as pool:
        times = list(pool.map(one, items))
    return time.perf_counter() - begin, times


def temporary(parent, account, bucket, **claims):
    b64 = lambda b: base64.urlsafe_b64encode(b).rstrip(b"=").decode()
    now = int(time.time())
    payload = {"bucket": bucket, **claims, "sub": account, "iss": parent.key, "aud": parent.host,
               "iat": now, "exp": now + 900}
    head = b64(b'{"alg":"HS256","typ":"JWT"}') + "." + b64(json.dumps(payload).encode())
    jwt = head + "." + b64(hmac.new(parent.secret.encode(), head.encode(), hashlib.sha256).digest())
    secret, token = sha(jwt.encode()), base64.b64encode(("jwt/" + jwt).encode()).decode()
    print(f"::add-mask::{secret}\n::add-mask::{token}", flush=True)
    return Store("R2 temporary", parent.host, bucket, "auto", parent.key, secret, token, parent.port)


def missing(label, store, prefix):
    for method in ("GET", "HEAD"):
        status, body = store.request(method, f"{prefix}/does-not-exist-{random.random()}")
        print(f"missing file, {label}, {method}: {status} {error_code(body) if body else ''}")


def quantile(v, q):
    v = sorted(v)
    return v[min(len(v) - 1, int(q * len(v)))]


def check():
    e = os.environ
    for name in ("R2_KEY_ID", "R2_SECRET"):
        v = e.get(name, "")
        print(f"{name}: {'missing' if not v else 'present, surrounding whitespace' if v != v.strip() else 'present'}")
        if not v:
            sys.exit(1)
    r2 = Store("R2", f"{e['R2_ACCOUNT']}.r2.cloudflarestorage.com", e["R2_BUCKET"], "auto",
               e["R2_KEY_ID"], e["R2_SECRET"])
    ok = True
    for method, body, want in (("PUT", b"hello", 200), ("GET", b"", 200), ("DELETE", b"", 204), ("GET", b"", 404)):
        status, answer = r2.request(method, "check/probe", body=body)
        good = status == want and (method != "GET" or status != 200 or answer == b"hello")
        ok = ok and good
        print(f"{method}: {status} {error_code(answer) if status >= 400 else ''} {'ok' if good else 'UNEXPECTED'}")
    sys.exit(0 if ok else 1)


def main():
    e = os.environ
    s3 = Store("S3", f"s3.{e['S3_REGION']}.amazonaws.com", e["S3_BUCKET"], e["S3_REGION"],
               e["AWS_ACCESS_KEY_ID"], e["AWS_SECRET_ACCESS_KEY"], e["AWS_SESSION_TOKEN"])
    host = f"{e['R2_ACCOUNT']}.r2.cloudflarestorage.com"
    r2 = Store("R2", host, e["R2_BUCKET"], "auto", e["R2_KEY_ID"], e["R2_SECRET"])
    run(s3, r2, e["S3_PREFIX"], e["R2_ACCOUNT"], "second-" + e.get("SEED", "1"))


def run(s3, r2, s3_prefix, account, prefix):
    items = sample(s3, s3_prefix)
    sizes = [s for _, s in items]
    print(f"{len(items)} files, {sum(sizes) / 1e6:.0f} MB, median {statistics.median(sizes) / 1e3:.0f} kB,"
          f" largest {max(sizes) / 1e6:.1f} MB")
    mine = [(f"{prefix}/{i:04d}", size) for i, (_, size) in enumerate(items)]

    print("## What R2 answers")
    missing("full key", r2, prefix)
    paths = {"prefixPaths": [prefix + "/"], "objectPaths": []}
    no_list = temporary(r2, account, r2.bucket, actions=["GetObject", "HeadObject", "PutObject"], paths=paths)
    with_list = temporary(r2, account, r2.bucket, paths=paths,
                          actions=["GetObject", "HeadObject", "PutObject", "ListObjectsV1", "ListObjectsV2"])
    print("temporary write inside the prefix:", no_list.request("PUT", prefix + "/probe", body=b"x")[0])
    print("temporary write outside it:", no_list.request("PUT", "outside/probe", body=b"x")[0])
    print("temporary delete:", no_list.request("DELETE", prefix + "/probe")[0])
    missing("temporary, no listing", no_list, prefix)
    missing("temporary, listing allowed", with_list, prefix)

    t = time.perf_counter()
    def put(item):
        status, body = r2.request("PUT", item[0], body=os.urandom(item[1]))
        if status != 200:
            raise SystemExit(f"upload to R2: {status} {error_code(body)}")
    with cf.ThreadPoolExecutor(16) as pool:
        list(pool.map(put, mine))
    print(f"uploaded to R2 in {time.perf_counter() - t:.1f} s")

    if os.environ.get("REREAD"):
        reread(r2, os.environ["REREAD"])
    results = {}
    print("## Reads\n| at once | round | store | s per 1,000 files | median ms | slowest 5% from ms |\n|---|---|---|---|---|---|")
    slowest = 0
    for number, workers in enumerate((8, 16, 8, 16, 8), 1):
        if left() < slowest * 2.5 + 5:
            print(f"stopped before round {number}: time budget")
            break
        pair = [(s3, items), (r2, mine)]
        for store, what in pair if number % 4 in (1, 2) else pair[::-1]:
            wall, times = read_all(store, what, workers)
            slowest = max(slowest, wall)
            results.setdefault((workers, store.name), []).append((wall * 1000 / len(what), times))
            print(f"| {workers} | {number} | {store.name} | {wall * 1000 / len(what):.1f} |"
                  f" {statistics.median(times) * 1e3:.0f} | {quantile(times, .95) * 1e3:.0f} |", flush=True)
    print("## Summary")
    for workers in (8, 16):
        a, b = results.get((workers, "S3")), results.get((workers, "R2"))
        if a and b:
            for name, r in (("S3", a), ("R2", b)):
                every = [x for _, ts in r for x in ts]
                print(f"{workers} at once, {name}: {statistics.mean(w for w, _ in r):.1f} s per 1,000 files,"
                      f" median {statistics.median(every) * 1e3:.0f} ms, 95% within {quantile(every, .95) * 1e3:.0f} ms")
            extra = statistics.mean(w for w, _ in b) - statistics.mean(w for w, _ in a)
            print(f"{workers} at once: R2 takes {extra:+.1f} s per 1,000 files (pass: at most +5)")


if __name__ == "__main__":
    check() if sys.argv[1:] == ["check"] else main()
