#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
#
# iotawatt-shim — lets an IotaWatt's InfluxDB v1 uploader write to VictoriaMetrics AND resume
# correctly after a restart.  Writes are proxied verbatim; the uploader's resume query
# (`SELECT LAST(...)`), which VictoriaMetrics cannot answer, is answered from the last sample the
# store actually holds.  Single file, Python 3 standard library only.  Run `--selftest` first.
#
# ⛔⛔ THERE IS NO INFLUXDB HERE, DESPITE THE PORT.  This listens on 8086 — InfluxDB's canonical
#    port — deliberately, so the device's uploader URL reads exactly as it would against a real
#    InfluxDB.  The point of the shim is that you do NOT run one.  A future reader who finds
#    8086 open and infers a database will draw the OPPOSITE conclusion from the intended one.
#
# ⛔⛔ THE SINGLE CORRECTNESS PROPERTY — NEVER SYNTHESIZE A STATUS CODE.
#    The device advances its datalog position on a 2xx.  If we answer 204 while the write did not
#    reach VictoriaMetrics, that data is gone PERMANENTLY *and* the next resume query confirms the
#    wrong position, so it is never re-sent.  Every upstream status — including 4xx and 5xx — is
#    returned UNCHANGED, and any failure to reach upstream returns 5xx.  There is no code path that
#    invents a 2xx.  This is the one thing that gets "helpfully" refactored away; `--selftest`
#    pins all three arms.
#
#    Safe:   shim dead / hanging / erroring  -> device is told the truth, holds position, backfills.
#    Unsafe: shim returns success without forwarding -> silent permanent loss, undetectable by
#            symptom.
#
# ⛔⛔ AND ITS MIRROR, WHICH GOVERNS /query — NEVER RETURN A TIMESTAMP NEWER THAN THE
#    DATA THE STORE HOLDS.  The device resumes *after* whatever we report, so too NEW skips those
#    records permanently, while too OLD merely re-uploads them.  ERR OLD, NEVER NEW.  On any doubt
#    answer "no last entry", which is what a plain proxy in front of VictoriaMetrics already
#    gets (the device then starts from now), and therefore never worse than that.
#
# /query is ANSWERED from the last sample VictoriaMetrics actually holds.  The verbatim proxy
#    REMAINS as the fallback for any query shape not recognised, which is what bounds the blast
#    radius of a parsing mistake to "no better than a plain proxy".
#    The wire contract was captured from a real device, not guessed (see below).

import argparse
import http.client
import http.server
import json
import os
import re
import socket
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

__version__ = "1.0.0"

DEFAULT_UPSTREAM = "http://127.0.0.1:8428"
DEFAULT_LISTEN = "0.0.0.0"
DEFAULT_PORT = 8086
DEFAULT_TIMEOUT = 20.0

# How far back to look for the last stored sample when answering a resume query.
# Bounds how long an outage can be and still be backfilled: past this, we answer "no last entry"
# and the device restarts from now, losing the gap. 30d is generous against a device datalog that
# holds ~1 year, while keeping the instant query cheap (a [1y] window over 5 s data is 6.3M points
# per series).
DEFAULT_LOOKBACK = "30d"

# ⛔⛔ DO NOT PASS `step` TO THE RESUME QUERY. TRIED 2026-08-25, DEPLOYED, MEASURED UNSAFE,
# REVERTED THE SAME HOUR. Kept here because the reasoning for adding it is genuinely compelling
# and someone will have it again.
#
# The pitch: VM's instant-query default `step` is 5 MINUTES, which quantises the answer to a 300 s
# grid — measured 340 s stale against a true last sample 15 s old, i.e. ~68 duplicate 5 s samples
# re-sent per resume. `&step=5s` narrows that to ~10 s. It looks like free precision.
#
# ⛔ IT IS NOT PRECISION. WITH A FINE STEP THE ANSWER TRACKS *NOW*, NOT THE STORE:
#
#     now         true_last  lag |   step=5s    delta |  default    delta
#     1787686095  1787686040  55 | 1787686065    -25  | 1787685900   140
#     1787686100  1787686090  10 | 1787686070     20  | 1787685900   190
#     1787686105  1787686090  15 | 1787686075     15  | 1787685900   190
#     1787686110  1787686090  20 | 1787686080     10  | 1787685900   190
#     1787686115  1787686090  25 | 1787686085      5  | 1787685900   190
#     1787686120  1787686090  30 | 1787686090      0  | 1787685900   190
#
# The step=5s column increments by EXACTLY 5 every 5 s — lockstep with wall clock. Because the
# lookback is [30d], last_over_time() finds a sample at EVERY eval grid point, so timestamp() of it
# yields the EVAL GRID POINT. A fine step simply makes that grid fine enough to equal now, which is
# the bare-instant-query defect this file's _vm_scalar docstring exists to prevent, reached by a
# different door. Row 1 shows it going NEGATIVE (-25) the moment ingestion lagged.
#
# ⛔ CORRECTED 2026-12-13 — THE NEXT PARAGRAPH IS ONLY HALF TRUE, AND THE FALSE HALF IS THE
# PERMANENT-LOSS DIRECTION: the 5 m grid is stale MOST of the time, but on a grid crossing during an upload
# lag the grid point lands AFTER the last sample (measured +25 s). The resume time now comes from
# tlast_over_time (the raw sample's own timestamp), which no step can move past the data. "No step"
# is kept as belt-and-braces and M9 still pins it.
#
# ★★ THE DEFAULT 5 m STEP IS NOT MERELY COARSER — ITS COARSENESS IS THE SAFETY MARGIN. This device
# uploads in BURSTS: `lag` swings 10 s -> 55 s above. An answer that tracks now overshoots during
# every burst gap; one pinned to a 300 s grid absorbs it. The duplicates are the price of the
# margin, and they are cheap (resume happens at uploader START only).
#
# ⚠ HOW THE FIRST MEASUREMENT GOT IT WRONG, because the same mistake is easy to repeat: the probe
# read `true_last` AFTER the answer, while ingestion was actively advancing. That ordering biases
# every sample toward "safe" and reported 9/9 non-negative. Read `now`, `true_last` and the answer
# TOGETHER, and cover a window where ingestion has stalled — the stalled case is the only one that
# matters, and it is the one a live-ingestion probe cannot see. Verify the instrument, not just
# the subject.

# ── The resume query, captured on the wire 2026-08-25 ─────────────────────────────────────────
#   POST /query   Content-Type: application/x-www-form-urlencoded
#   db=iotawatt&epoch=s&q= SELECT LAST(Hz) FROM iotawatt  WHERE device='iotawatt' AND sensor='frequency'
#
# ⚠ Note the irregular whitespace in the real payload — a leading space after `q=`, and a DOUBLE
#   space before WHERE. Both regexes below use \s+ / \s* throughout for that reason; do not
#   "tidy" them into literal single spaces.
INFLUX_LAST_RE = re.compile(
    r"""^\s*SELECT\s+LAST\s*\(\s*(?P<field>[A-Za-z_][A-Za-z0-9_]*)\s*\)\s+
         FROM\s+(?P<meas>[A-Za-z_][A-Za-z0-9_]*)\s*
         (?:WHERE\s+(?P<where>.*?))?\s*$""",
    re.IGNORECASE | re.VERBOSE,
)
TAG_RE = re.compile(r"(?P<k>[A-Za-z_][A-Za-z0-9_]*)\s*=\s*'(?P<v>[^']*)'")

# `epoch=` decides the unit of the `time` column we return. The device sends `s`.
# ⛔ An epoch we do not understand must FALL BACK TO THE PROXY, never be guessed: emitting seconds
#    where nanoseconds were asked for would place the resume point ~1.8e9 seconds in the PAST
#    (harmless, a full re-upload) — but the reverse would place it in the FUTURE, which is the
#    permanent-loss case (the device skips everything up to it). Not guessing is cheaper than reasoning about which way each mistake goes.
EPOCH_MULTIPLIER = {"s": 1, "ms": 10 ** 3, "u": 10 ** 6, "us": 10 ** 6, "ns": 10 ** 9}

# The device sends Content-Length (measured on the wire 2026-08-25: 1380 bytes for a 10-interval
# `bulk send` batch), never chunked, and no Expect: 100-continue.  This cap exists only so a
# malformed or hostile request cannot exhaust memory; it is ~750x the observed batch.
MAX_BODY = 1024 * 1024

# Hop-by-hop headers must not be forwarded (RFC 9110 §7.6.1).  Host is dropped because urllib
# recomputes it for the upstream; Content-Length because urllib sets it from the body we pass.
SKIP_REQUEST_HEADERS = {
    "host", "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailer", "transfer-encoding", "upgrade", "content-length",
}
SKIP_RESPONSE_HEADERS = SKIP_REQUEST_HEADERS | {"date", "server"}

# ── Path allow-list ───────────────────────────────────────────────────────────────────────────────
# The IotaWatt uploader calls only /write, /query and /ping (InfluxDB v1; the /influx/ prefixed forms
# are the same endpoints under the alias VictoriaMetrics also accepts).  Everything else on the
# upstream port — VictoriaMetrics' admin and delete APIs included — has no business being reachable
# THROUGH the shim, which listens on all interfaces with no auth.
#
#   strict (the DEFAULT): only FORWARD_PATHS are forwarded; anything else gets 403 and is NEVER
#       sent upstream.  403 is not a 2xx, so the status-code rule above is untouched.
#   --proxy-all-paths: the old behaviour, forward every path verbatim.  Logs a warning at start.
#
# In BOTH modes a path outside LABELLED_PATHS is counted as path="other": the path is client input,
# and as a metric label it would let any client mint one new series per made-up URL.
WRITE_PATHS = frozenset({"/write", "/influx/write"})
QUERY_PATHS = frozenset({"/query", "/influx/query"})
FORWARD_PATHS = WRITE_PATHS | QUERY_PATHS | {"/ping"}
LABELLED_PATHS = FORWARD_PATHS | {"/metrics"}


class Metrics:
    """Served at /metrics.  A producer whose output can legitimately be empty must publish its
    COUNT separately from its contents: a quiet store and a dead data path look the same otherwise.
    Scrape these and alert on them, especially if your alerting cannot query the store the
    IotaWatt data itself lands in."""

    def __init__(self):
        self._lock = threading.Lock()
        self.writes_forwarded = 0
        self.write_errors = {}          # code (str) -> count
        self.resume_queries = 0
        self.requests = {}              # (method, path) -> count
        self.started = time.time()

    def note_request(self, method, path):
        with self._lock:
            self.requests[(method, path)] = self.requests.get((method, path), 0) + 1

    def note_write(self, status):
        with self._lock:
            if isinstance(status, int) and 200 <= status < 300:
                self.writes_forwarded += 1
            else:
                key = str(status)
                self.write_errors[key] = self.write_errors.get(key, 0) + 1

    def note_resume_query(self):
        with self._lock:
            self.resume_queries += 1

    def render(self):
        with self._lock:
            out = [
                "# HELP iotawatt_shim_writes_forwarded_total Writes forwarded upstream and accepted (2xx).",
                "# TYPE iotawatt_shim_writes_forwarded_total counter",
                f"iotawatt_shim_writes_forwarded_total {self.writes_forwarded}",
                "# HELP iotawatt_shim_write_errors_total Writes upstream REFUSED or could not be delivered.",
                "# TYPE iotawatt_shim_write_errors_total counter",
            ]
            # Always emit the series, even at zero: a counter that springs into existence on first
            # error makes increase() over the transition unreliable, and an absent series reads the
            # same as a healthy one.
            if not self.write_errors:
                out.append('iotawatt_shim_write_errors_total{code="none"} 0')
            for code, n in sorted(self.write_errors.items()):
                out.append(f'iotawatt_shim_write_errors_total{{code="{code}"}} {n}')
            out += [
                "# HELP iotawatt_shim_resume_queries_total Resume queries received from the device.",
                "# TYPE iotawatt_shim_resume_queries_total counter",
                f"iotawatt_shim_resume_queries_total {self.resume_queries}",
                "# HELP iotawatt_shim_requests_total All inbound requests by method and path.",
                "# TYPE iotawatt_shim_requests_total counter",
            ]
            for (method, path), n in sorted(self.requests.items()):
                out.append(f'iotawatt_shim_requests_total{{method="{method}",path="{path}"}} {n}')
            out += [
                "# HELP iotawatt_shim_start_time_seconds Unix start time of the shim process.",
                "# TYPE iotawatt_shim_start_time_seconds gauge",
                f"iotawatt_shim_start_time_seconds {self.started:.0f}",
            ]
        return "\n".join(out) + "\n"


def log(event, **fields):
    """One JSON object per line on stdout (journald, docker logs, etc.).
    A collector must be able to say why it is producing
    nothing, on the same channel it produces on.  Without this the symptom is an empty store, which
    is indistinguishable from a quiet one."""
    rec = {"event": event}
    rec.update(fields)
    sys.stdout.write(json.dumps(rec, sort_keys=True) + "\n")
    sys.stdout.flush()


class Handler(http.server.BaseHTTPRequestHandler):
    # The device uses HTTP/1.1 persistent connections (measured: no Connection header, one socket
    # reused across requests).  Python's default is HTTP/1.0, which would close after every reply
    # and force a reconnect per batch.  Functional either way, but this matches what it expects.
    protocol_version = "HTTP/1.1"

    upstream = DEFAULT_UPSTREAM
    metrics = None
    timeout = DEFAULT_TIMEOUT
    lookback = DEFAULT_LOOKBACK
    proxy_all_paths = False

    # BaseHTTPRequestHandler logs to stderr in its own format; route it through our JSON logger so
    # everything lands on one channel with one shape.
    def log_message(self, fmt, *args):
        log("http", detail=fmt % args, peer=self.client_address[0])

    def do_GET(self):
        self._safe_dispatch()

    def do_POST(self):
        self._safe_dispatch()

    def do_HEAD(self):
        self._safe_dispatch()

    def _safe_dispatch(self):
        """Any unhandled exception becomes a 500 — never an absent response.

        ⚠ FOUND BY MUTATION TESTING, not by review: neutering the epoch guard raised a KeyError,
        which propagated out of the handler and closed the connection with NO reply at all. The
        client then sees a transport error rather than a status.

        That is *safe* by the status-code rule above — the device is told nothing, so it holds its datalog
        position and retries — but it is ambiguous, indistinguishable from a network fault, and it
        made a fixture unable to tell "the guard fired" from "the process crashed". A defined 500
        is both safer to reason about and honest.

        ⛔ 500 and never a 2xx: this path exists precisely because we do NOT know what went wrong,
        and inventing success there is the permanent-loss defect.
        """
        try:
            self._dispatch()
        except Exception as exc:  # noqa: BLE001 - deliberate catch-all, see docstring
            log("handler_error", path=self.path, error=repr(exc))
            try:
                self._respond(500, b"shim internal error\n", {"Content-Type": "text/plain"})
            except Exception:
                pass  # headers already sent; the connection close is all we have left

    def _path_only(self):
        return self.path.split("?", 1)[0]

    def _dispatch(self):
        path = self._path_only()
        self.metrics.note_request(self.command, path if path in LABELLED_PATHS else "other")

        # Our own metrics endpoint is terminated here, never proxied.  IotaWatt calls only /write,
        # /query and /ping, so the namespace does not collide.
        if path == "/metrics":
            return self._serve_metrics()

        body = self._read_body()
        if body is None:
            return  # _read_body already answered

        # Refuse AFTER reading the body, so a keep-alive connection stays in sync.
        if path not in FORWARD_PATHS and not self.proxy_all_paths:
            log("refused_path", method=self.command, path=path[:200], peer=self.client_address[0])
            return self._respond(403, b"path not forwarded by iotawatt-shim (see --proxy-all-paths)\n",
                                 {"Content-Type": "text/plain"})

        if path in QUERY_PATHS:
            self.metrics.note_resume_query()
            # The resume query fires only at uploader START, so this line runs a handful of
            # times ever.  Log it in FULL — the device's own message log does not show the exact
            # query string, and it is what you need if a firmware change alters its shape.
            log("resume_query",
                method=self.command, path=self.path,
                headers={k.lower(): v for k, v in self.headers.items()},
                body=body.decode("utf-8", "replace")[:4096])
            return self.handle_query(body)

        return self._proxy(body, is_write=(path in WRITE_PATHS))

    def _serve_metrics(self):
        payload = self.metrics.render().encode()
        self._respond(200, payload, {"Content-Type": "text/plain; version=0.0.4"})

    def _read_body(self):
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            self._respond(400, b"bad Content-Length\n", {"Content-Type": "text/plain"})
            return None
        if length < 0 or length > MAX_BODY:
            self._respond(413, b"body too large\n", {"Content-Type": "text/plain"})
            return None
        return self.rfile.read(length) if length else b""

    def handle_query(self, body):
        """Answer the resume query from the last sample VictoriaMetrics actually holds.

        ⛔⛔ THE CORRECTNESS PROPERTY IS THE MIRROR OF THE /write RULE AND POINTS THE OTHER WAY:
            NEVER RETURN A TIMESTAMP NEWER THAN THE DATA THE STORE HOLDS.
        The device resumes *after* whatever we report. Too NEW and it skips those records
        permanently — the same silent unrecoverable loss as a lying /write. Too OLD and it merely
        re-uploads, costing duplicate samples on an instance with dedup off. ERR OLD, NEVER NEW.

        ⇒ On ANY doubt — unparsable query, unknown epoch, upstream error, empty result — answer
        "no last entry", which drops the device back to plain-proxy behaviour (start from now).
        That bounds the worst case at "no better than a plain proxy", never worse.
        """
        params = urllib.parse.parse_qs(body.decode("utf-8", "replace"), keep_blank_values=True)
        q = (params.get("q") or [""])[0]
        epoch = (params.get("epoch") or [""])[0]

        m = INFLUX_LAST_RE.match(q)
        if not m or epoch not in EPOCH_MULTIPLIER:
            # Not a shape we understand. Proxy it — that reproduces plain-proxy behaviour
            # exactly, which is the whole reason the proxy path stays in place.
            log("query_unhandled", q=q[:512], epoch=epoch,
                reason="unparsed" if not m else "unknown_epoch")
            return self._proxy(body, is_write=False)

        measurement, field = m.group("meas"), m.group("field")
        tags = TAG_RE.findall(m.group("where") or "")
        # VictoriaMetrics composes `measurement_field` from Influx line protocol, so this is the
        # inverse of how the data arrived. ⚠ Case-sensitive on BOTH sides — the device generates
        # the write's field key and this query's LAST(<field>) token from the same $units value,
        # which is why the capitals are a correctness property and not a preference.
        metric = f"{measurement}_{field}"
        matchers = ",".join(f'{k}="{v}"' for k, v in tags)
        selector = f"{metric}{{{matchers}}}" if matchers else metric

        # Evaluate both halves at ONE explicit instant so the time and the value cannot come from
        # different evaluations.
        at = time.time()
        ts = self._vm_scalar(f"tlast_over_time({selector}[{self.lookback}])", at)
        val = self._vm_scalar(f"last_over_time({selector}[{self.lookback}])", at)

        if ts is None or val is None:
            log("query_no_data", metric=metric, matchers=matchers, lookback=self.lookback)
            return self._respond_json({"results": [{"statement_id": 0}]})

        stamped = int(ts * EPOCH_MULTIPLIER[epoch])
        log("query_answered", metric=metric, matchers=matchers,
            epoch=epoch, time=stamped, value=val, behind_secs=round(at - ts, 1))
        return self._respond_json({"results": [{"statement_id": 0, "series": [{
            "name": measurement,
            "columns": ["time", "last"],
            "values": [[stamped, val]],
        }]}]})

    def _vm_scalar(self, expr, at):
        """One instant query against upstream; returns a float or None. Never raises.

        ⛔⛔ THE RESUME TIME MUST COME FROM `tlast_over_time(...)` — the timestamp of the last RAW
        sample — NEVER FROM A RESULT'S OWN TIMESTAMP, AND NOT FROM `timestamp(last_over_time(...))`.

        ⛔ CORRECTED 2026-12-13: this docstring used to prescribe `timestamp(last_over_time(...))`.
        That returns the 5-minute EVALUATION GRID POINT, not the sample's time. Measured on the real
        device series: at now=1797213330 it answered 1797213300 while the last raw sample (from
        /api/v1/export) was 1797213275 — 25 s NEWER than the data, because a grid boundary passed
        while the device's bursty uploads lagged. Rare (a restart must land in that window) but it
        is the permanent-loss direction. `tlast_over_time` reads the raw sample's own timestamp;
        measured with VM's default 30 s latency offset it lands ~20-30 s OLDER than the newest raw
        sample, i.e. a few duplicates, the safe direction. It is MetricsQL (VictoriaMetrics only).

        The history below is why NEITHER a bare query NOR a result timestamp may be used.
        Measured 2026-08-25 against the live store: a bare `iotawatt_Hz` instant query returns the
        EVALUATION time, not the sample's, because lookback moves samples to the eval instant.
        Wall clock 1787678492 -> bare query said 1787678492 while the real last sample was
        1787678440 — 52 s in the FUTURE, and unbounded once ingestion stalls. Using it would make
        the device skip everything in that gap, on every resume.

        ⛔ CORRECTED 2026-08-25 (same day, after the first deploy): this said `last_over_time`
        measured "consistently ~2 min OLD ... ~25 duplicate samples". BOTH NUMBERS WERE WRONG.
        Re-measured against the live store it was 90-340 s stale and SNAPPED TO A 300 s GRID —
        VM's instant-query default `step` is 5 m. At 5 s data, 340 s is ~68 duplicate samples, not
        ~25. The DIRECTION was right and is what matters; the magnitude was understated ~3x. Kept
        as a correction rather than overwritten, because a measured number in a comment reads as
        settled and is exactly what the next reader would re-cite.

        ⛔ AND DO NOT "FIX" THAT STALENESS BY PASSING `step` — it was tried, deployed and measured
        UNSAFE the same day. The 300 s quantisation IS the safety margin against this device's
        bursty uploads. See the DO NOT PASS `step` block near DEFAULT_LOOKBACK for the numbers.
        """
        url = (self.upstream + "/api/v1/query?"
               + urllib.parse.urlencode({"query": expr, "time": f"{at:.3f}"}))
        try:
            with urllib.request.urlopen(url, timeout=self.timeout) as resp:
                doc = json.loads(resp.read())
            result = doc.get("data", {}).get("result") or []
            if doc.get("status") != "success" or not result:
                return None
            return float(result[0]["value"][1])
        except Exception as exc:
            # Deliberately swallowed HERE and only here: the caller turns None into "no last
            # entry", which is the safe answer. This is NOT the /write path, where swallowing a
            # failure is the permanent-loss defect the status-code rule exists to prevent.
            log("vm_query_error", expr=expr, error=repr(exc))
            return None

    def _respond_json(self, doc):
        payload = json.dumps(doc, separators=(",", ":")).encode()
        self._respond(200, payload, {"Content-Type": "application/json"})

    def _proxy(self, body, is_write):
        url = self.upstream + self.path
        headers = {k: v for k, v in self.headers.items()
                   if k.lower() not in SKIP_REQUEST_HEADERS}
        req = urllib.request.Request(url, data=body, headers=headers, method=self.command)

        status, rbody, rheaders = None, b"", {}
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                status = resp.status
                rbody = resp.read()
                rheaders = {k: v for k, v in resp.headers.items()
                            if k.lower() not in SKIP_RESPONSE_HEADERS}
        except urllib.error.HTTPError as exc:
            # ⛔ Upstream REFUSED it.  Propagate its status UNCHANGED — this is a real answer from
            # VictoriaMetrics and the device must see it, so it holds position and retries.
            status = exc.code
            try:
                rbody = exc.read()
            except Exception:
                rbody = b""
            rheaders = {k: v for k, v in (exc.headers or {}).items()
                        if k.lower() not in SKIP_RESPONSE_HEADERS}
        except Exception as exc:
            # ⛔⛔ Could not reach upstream at all, or the reply was unreadable.  502 — NEVER 2xx.
            # This also covers the AMBIGUOUS case: upstream may have COMMITTED the write and then
            # the connection dropped before we read the reply.  Answering 5xx there is deliberate
            # and accepted — the device re-sends and the cost is at most DUPLICATE samples on an
            # instance with dedup off.  The alternative (guessing 2xx) is the permanent-loss case.
            status = 502
            rbody = b"upstream unreachable\n"
            rheaders = {"Content-Type": "text/plain"}
            log("upstream_error", path=self.path, error=repr(exc))

        if is_write:
            self.metrics.note_write(status if status is not None else "transport")

        self._respond(status, rbody, rheaders)

    def _respond(self, status, body, headers):
        self.send_response_only(status)
        for k, v in headers.items():
            self.send_header(k, v)
        # A 204 carries no body ever and is self-delimiting, so it must NOT get a Content-Length.
        # Everything else needs an accurate one or HTTP/1.1 keep-alive desynchronises the stream.
        if status == 204 or self.command == "HEAD":
            body = b""
        else:
            self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)


class Server(http.server.ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    # ⚠ NO server_bind OVERRIDE HERE, DELIBERATELY — and this comment exists because the obvious
    # "hardening" was written, measured, and DISPROVEN on 2026-08-25.
    #
    # The intuitive claim — repeated widely, and believed here for about twenty minutes — is that
    # HTTPServer.server_bind calls socket.getfqdn(), a REVERSE DNS LOOKUP, and therefore couples
    # daemon startup to DNS health.  That would matter on a host whose resolver is flaky.
    #
    # MEASURED, on both hosts, instead of reasoned about:
    #     laptop  getfqdn('127.0.0.1') -> 'localhost'                          0.003s
    #     Linux   getfqdn('0.0.0.0')   -> '<host>.<domain>'                     0.000s
    # It resolves from /etc/hosts and nsswitch, never the network.  There is no DNS coupling to
    # remove, so an override would be three lines of code and a paragraph of comment defending a
    # hazard that does not exist.
    #
    # What actually cost 17s of an 17.8s self-test run was macOS's LOCAL NETWORK PRIVACY PROMPT
    # blocking the process — one-time, macOS-only, nothing to do with this daemon or with Linux.
    # Attributing it to getfqdn was a guess that fit the timing.
    #
    # ⚠ WHAT TRIGGERED THAT PROMPT IS UNEXPLAINED, and saying so is the point: getfqdn resolves
    #   from /etc/hosts without touching the network, so it was not the call blamed above. The cost
    #   is established; the cause is not. Left open rather than closed with a second guess.
    #
    # Kept as a comment rather than deleted silently: without it, the next reader has the same
    # intuition, no measurement arguing against it, and adds the override back.


def serve(listen, port, upstream, timeout, lookback, proxy_all_paths=False):
    metrics = Metrics()
    Handler.upstream = upstream.rstrip("/")
    Handler.metrics = metrics
    Handler.timeout = timeout
    Handler.lookback = lookback
    Handler.proxy_all_paths = proxy_all_paths
    httpd = Server((listen, port), Handler)
    if proxy_all_paths:
        log("warning", detail="--proxy-all-paths: EVERY path is forwarded upstream, including its "
            "admin and delete APIs; anyone who can reach this port can call them")
    log("listening", listen=listen, port=port, upstream=Handler.upstream,
        note="NOT an InfluxDB - an IotaWatt shim in front of VictoriaMetrics")
    httpd.serve_forever()


# --------------------------------------------------------------------------------------------
# Self-test.  No host, no network beyond loopback, no credential.
#
# The three status-code arms are the whole point: a proxy that answers 204 while dropping the write is the
# one unsafe state, it is undetectable by symptom, and it is EXACTLY what gets introduced while
# making a proxy "robust".  A fixture is the only thing that argues against that refactor.
# --------------------------------------------------------------------------------------------

class _FakeUpstream(http.server.BaseHTTPRequestHandler):
    status = 204
    payload = b""
    seen = []

    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    # Stands in for VictoriaMetrics' /api/v1/query. `vm_result` is the float the next
    # instant query returns, or None to return an empty result set (the "no data" arm).
    vm_result = None

    def _handle(self):
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        _FakeUpstream.seen.append({"method": self.command, "path": self.path, "body": body})

        if self.path.startswith("/api/v1/query"):
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            expr = (qs.get("query") or [""])[0]
            if _FakeUpstream.vm_result is None:
                doc = {"status": "success", "data": {"resultType": "vector", "result": []}}
            else:
                # tlast_over_time(...) yields the sample time; last_over_time(...) the value.
                v = (_FakeUpstream.vm_result[0] if expr.startswith("tlast_over_time(")
                     else _FakeUpstream.vm_result[1])
                doc = {"status": "success", "data": {"resultType": "vector", "result": [
                    {"metric": {}, "value": [1787678492, str(v)]}]}}
            payload = json.dumps(doc).encode()
            self.send_response_only(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return

        self.send_response_only(self.status)
        if self.status != 204:
            self.send_header("Content-Length", str(len(self.payload)))
        self.end_headers()
        if self.status != 204 and self.payload:
            self.wfile.write(self.payload)

    do_GET = _handle
    do_POST = _handle


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def _request(port, method, path, body=b""):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    conn.request(method, path, body=body,
                 headers={"Content-Type": "application/x-www-form-urlencoded"})
    resp = conn.getresponse()
    out = (resp.status, resp.read())
    conn.close()
    return out


def selftest():
    failures = []

    def check(name, cond, detail=""):
        if cond:
            print(f"  ok   {name}")
        else:
            print(f"  FAIL {name} {detail}")
            failures.append(name)

    up_port = _free_port()
    shim_port = _free_port()
    # Reuse Server so the fake upstream has the same daemon_threads / allow_reuse_address posture
    # as the real one; nothing subtler than that.
    up = Server(("127.0.0.1", up_port), _FakeUpstream)
    threading.Thread(target=up.serve_forever, daemon=True).start()

    metrics = Metrics()
    Handler.upstream = f"http://127.0.0.1:{up_port}"
    Handler.metrics = metrics
    Handler.timeout = 5.0
    shim = Server(("127.0.0.1", shim_port), Handler)
    threading.Thread(target=shim.serve_forever, daemon=True).start()
    time.sleep(0.2)

    print("status arm 1 — upstream 204 => shim 204 (the happy path must stay 204)")
    _FakeUpstream.status, _FakeUpstream.payload, _FakeUpstream.seen = 204, b"", []
    st, _ = _request(shim_port, "POST", "/write?precision=s&db=iotawatt", b"m,t=1 v=2 3")
    check("204 propagated", st == 204, f"got {st}")
    check("body forwarded verbatim",
          bool(_FakeUpstream.seen) and _FakeUpstream.seen[0]["body"] == b"m,t=1 v=2 3")
    check("query string forwarded verbatim",
          bool(_FakeUpstream.seen) and _FakeUpstream.seen[0]["path"] == "/write?precision=s&db=iotawatt",
          _FakeUpstream.seen[0]["path"] if _FakeUpstream.seen else "")

    print("status arm 2 — upstream NON-2xx => shim returns THAT SAME status, never 2xx")
    for code in (400, 429, 500, 503):
        _FakeUpstream.status, _FakeUpstream.payload, _FakeUpstream.seen = code, b"nope", []
        st, _ = _request(shim_port, "POST", "/write?db=iotawatt", b"m v=1 2")
        check(f"{code} propagated unchanged", st == code, f"got {st}")
        check(f"{code} is not a success", not (200 <= st < 300), f"got {st}")

    print("status arm 3 — upstream UNREACHABLE => 5xx, and above all NEVER 2xx")
    dead = _free_port()
    Handler.upstream = f"http://127.0.0.1:{dead}"
    st, _ = _request(shim_port, "POST", "/write?db=iotawatt", b"m v=1 2")
    check("unreachable yields 5xx", 500 <= st < 600, f"got {st}")
    check("unreachable is NOT 2xx (the permanent-loss case)", not (200 <= st < 300), f"got {st}")
    Handler.upstream = f"http://127.0.0.1:{up_port}"

    print("metrics — the data path's own health signal")
    body = metrics.render()
    check("writes_forwarded counted exactly the 2xx write",
          "iotawatt_shim_writes_forwarded_total 1" in body, body)
    check("write_errors carries the refused codes",
          all(f'code="{c}"' in body for c in (400, 429, 500, 503, 502)), body)
    st, mb = _request(shim_port, "GET", "/metrics")
    check("/metrics served locally, not proxied", st == 200 and b"iotawatt_shim_" in mb, f"got {st}")

    print("path allow-list — strict by default; only /write, /query, /ping are forwarded")
    Handler.proxy_all_paths = False
    _FakeUpstream.status, _FakeUpstream.payload, _FakeUpstream.seen = 204, b"", []
    st, _ = _request(shim_port, "POST", "/api/v1/admin/tsdb/delete_series?match[]=x", b"")
    check("strict: unknown path refused with 403", st == 403, f"got {st}")
    check("strict: refused path NEVER forwarded upstream", _FakeUpstream.seen == [],
          _FakeUpstream.seen)
    _FakeUpstream.seen = []
    st, _ = _request(shim_port, "POST", "/influx/write?db=iotawatt", b"m v=1 2")
    check("strict: /influx/write forwarded", st == 204 and len(_FakeUpstream.seen) == 1, f"got {st}")
    _FakeUpstream.seen = []
    st, _ = _request(shim_port, "GET", "/ping")
    check("strict: /ping forwarded", st == 204 and len(_FakeUpstream.seen) == 1, f"got {st}")
    body = metrics.render()
    check("unknown path counted as path=\"other\", never by its own name",
          'path="other"' in body and "delete_series" not in body, body)
    Handler.proxy_all_paths = True
    _FakeUpstream.seen = []
    st, _ = _request(shim_port, "POST", "/api/v1/admin/tsdb/delete_series?match[]=x", b"")
    check("--proxy-all-paths: unknown path forwarded verbatim",
          st == 204 and [s["path"] for s in _FakeUpstream.seen]
          == ["/api/v1/admin/tsdb/delete_series?match[]=x"], _FakeUpstream.seen)
    Handler.proxy_all_paths = False

    print("resume — /query answered from the store's last sample")
    # ★ THE EXACT BYTES CAPTURED ON THE WIRE 2026-08-25, including the leading space after `q=`
    #   and the DOUBLE space before WHERE. Verified against the wire Content-Length (100 / 111),
    #   so this is the real payload and not a tidied re-typing of it.
    REAL_HZ = (b"db=iotawatt&epoch=s&q= SELECT LAST(Hz) FROM iotawatt "
               b" WHERE device='iotawatt' AND sensor='frequency'")
    REAL_VOLTS = (b"db=iotawatt&epoch=s&q= SELECT LAST(Volts) FROM iotawatt "
                  b" WHERE device='iotawatt' AND sensor='voltage_reference'")
    check("fixture is the captured payload, byte for byte", len(REAL_HZ) == 100, len(REAL_HZ))
    check("second fixture likewise", len(REAL_VOLTS) == 111, len(REAL_VOLTS))

    _FakeUpstream.vm_result, _FakeUpstream.seen = (1787678400.0, 59.9873), []
    st, qb = _request(shim_port, "POST", "/query", REAL_HZ)
    doc = json.loads(qb)
    series = doc["results"][0].get("series", [{}])[0]
    check("answered 200 with InfluxDB v1 shape", st == 200 and "results" in doc, f"got {st}")
    check("columns are time+last", series.get("columns") == ["time", "last"], series.get("columns"))
    check("measurement name echoed", series.get("name") == "iotawatt", series.get("name"))
    check("epoch=s -> integer SECONDS", series.get("values") == [[1787678400, 59.9873]],
          series.get("values"))

    exprs = [urllib.parse.parse_qs(urllib.parse.urlparse(s["path"]).query)["query"][0]
             for s in _FakeUpstream.seen if s["path"].startswith("/api/v1/query")]
    check("metric composed measurement_field WITH CAPITALS",
          any("iotawatt_Hz{" in e for e in exprs), exprs)
    check("WHERE tags became label matchers",
          any('device="iotawatt"' in e and 'sensor="frequency"' in e for e in exprs), exprs)
    # ⛔⛔ THE ONE THAT PREVENTS PERMANENT DATA LOSS. A bare instant query returns the EVALUATION
    # time, measured 52 s NEWER than the real last sample — the device would skip that window on
    # every resume. It must ask last_over_time(), whose answer is always <= the true last sample.
    # ⛔⛔ And NOT timestamp(last_over_time(...)) either: that returns the 5-min eval GRID POINT,
    # measured 25 s newer than the raw last sample on a grid crossing (2026-12-13). Only the raw
    # sample's own timestamp is safe. Structural, because the fake returns canned values.
    check("asks tlast_over_time(...) for the resume time, NOT a grid point or a bare query",
          any(e.startswith("tlast_over_time(") for e in exprs)
          and not any(e.startswith("timestamp(") for e in exprs), exprs)
    # ⛔⛔ ASSERTS AN ABSENCE, AND THAT IS THE POINT. Passing `step` was tried, deployed and
    # measured UNSAFE on 2026-08-25: with a fine step the answer tracks NOW rather than the store
    # (it incremented by exactly 5 every 5 s) and went NEGATIVE -25 s the moment ingestion lagged.
    # VM's default 5 m grid is the safety margin against this device's bursty uploads. A STRUCTURAL
    # check is the only kind that can see this — _FakeUpstream returns a canned value, so the
    # parameter changes no OUTPUT any runtime assertion could observe. Assert the REQUEST.
    steps = [urllib.parse.parse_qs(urllib.parse.urlparse(s["path"]).query).get("step", [None])[0]
             for s in _FakeUpstream.seen if s["path"].startswith("/api/v1/query")]
    check("query passes NO step (the 5m default grid IS the safety margin)",
          bool(steps) and all(st is None for st in steps), steps)
    # ⚠ `< time.time()` was the first form of this check and it is USELESS: substituting the
    # evaluation instant for the store's timestamp also satisfies it, which is the exact defect the
    # check is named after. Assert a real margin instead.
    check("time returned is the STORE's, not now (err old, never new)",
          time.time() - series["values"][0][0] > 60, series["values"][0][0])

    print("resume — every doubtful case degrades to plain-proxy behaviour, never worse")
    _FakeUpstream.vm_result, _FakeUpstream.seen = None, []
    st, qb = _request(shim_port, "POST", "/query", REAL_HZ)
    doc = json.loads(qb)
    check("no data -> 'no last entry', no series key",
          st == 200 and "series" not in doc["results"][0], qb)

    # `ns` IS supported, and this arm exists because the first draft of this fixture used it as the
    # "unknown epoch" case and FAILED — the test was wrong, not the code. Pinned rather than
    # deleted: the unit conversion is exactly the kind of thing that would otherwise go unchecked.
    _FakeUpstream.vm_result, _FakeUpstream.seen = (1787678400.0, 59.9873), []
    st, qb = _request(shim_port, "POST", "/query",
                      b"db=iotawatt&epoch=ns&q= SELECT LAST(Hz) FROM iotawatt")
    ns = json.loads(qb)["results"][0]["series"][0]["values"][0][0]
    check("epoch=ns -> nanoseconds", ns == 1787678400 * 10 ** 9, ns)

    # `h` and `m` are real InfluxDB epoch values we deliberately do NOT support: emitting an hour
    # granularity resume point would round the device's position, and rounding UP is the
    # permanent-loss direction. Falling back is cheaper than reasoning about which way it rounds.
    _FakeUpstream.status, _FakeUpstream.payload, _FakeUpstream.seen = 200, b'{"stub":1}', []
    st, qb = _request(shim_port, "POST", "/query",
                      b"db=iotawatt&epoch=h&q= SELECT LAST(Hz) FROM iotawatt")
    check("UNSUPPORTED epoch falls back to the proxy", qb == b'{"stub":1}', qb)

    _FakeUpstream.seen = []
    st, qb = _request(shim_port, "POST", "/query", b"db=iotawatt&epoch=s&q=SHOW DATABASES")
    check("unparsable query falls back to the proxy", qb == b'{"stub":1}', qb)

    check("resume queries counted", "iotawatt_shim_resume_queries_total" in metrics.render())

    shim.shutdown()
    up.shutdown()

    print()
    if failures:
        print(f"SELFTEST FAILED: {len(failures)} check(s): {', '.join(failures)}")
        return 1
    print("selftest OK")
    return 0


def main():
    ap = argparse.ArgumentParser(description="IotaWatt InfluxDB-v1 shim (NOT an InfluxDB)")
    ap.add_argument("--listen", default=os.environ.get("SHIM_LISTEN", DEFAULT_LISTEN))
    ap.add_argument("--port", type=int, default=int(os.environ.get("SHIM_PORT", DEFAULT_PORT)))
    ap.add_argument("--upstream", default=os.environ.get("SHIM_UPSTREAM", DEFAULT_UPSTREAM))
    ap.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT)
    ap.add_argument("--lookback", default=os.environ.get("SHIM_LOOKBACK", DEFAULT_LOOKBACK))
    ap.add_argument("--proxy-all-paths", action="store_true",
                    help="forward EVERY path upstream (default: only /write, /query, /ping)")
    ap.add_argument("--selftest", action="store_true")
    ap.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    args = ap.parse_args()
    if args.selftest:
        return selftest()
    serve(args.listen, args.port, args.upstream, args.timeout, args.lookback, args.proxy_all_paths)
    return 0


if __name__ == "__main__":
    sys.exit(main())
