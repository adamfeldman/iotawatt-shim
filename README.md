# iotawatt-shim

Lets an [IotaWatt](https://iotawatt.com/) upload to [VictoriaMetrics](https://victoriametrics.com/)
through its built-in [InfluxDB v1 uploader](https://docs.iotawatt.com/en/master/influxDB.html),
**and resume correctly after a restart**.

> Written with AI: the code, its self-test and this README were written by Claude (Opus 5 and
> Opus 5.5, in Claude Code), with the owner of this repo directing the work and running it against
> his own IotaWatt. It has run in production since August 2026.

**Status: works for me.** It runs against one IotaWatt and one VictoriaMetrics single-node
instance. PRs welcome; no warranty; issues may or may not get a reply.

**License:** MIT. See [LICENSE](LICENSE).

**Prior art:** [richiesams/iotawatt_upload_proxy](https://github.com/richiesams/iotawatt_upload_proxy)
(Go) takes the same approach and predates this one.

## Contents

- [The problem](#the-problem)
- [What the shim does](#what-the-shim-does)
- [Pitfall 1: a bare instant query returns the evaluation time](#pitfall-1-a-bare-instant-query-returns-the-evaluation-time)
- [Pitfall 2: `timestamp(last_over_time(...))` looks right and is usually right](#pitfall-2-timestamplast_over_time-looks-right-and-is-usually-right)
- [Pitfall 3: `&step=` looks like free precision](#pitfall-3-step-looks-like-free-precision)
- [What the fix costs](#what-the-fix-costs)
- [Security: who can reach port 8086](#security-who-can-reach-port-8086)
- [Install](#install)
- [Run it under systemd](#run-it-under-systemd)
- [IotaWatt uploader settings](#iotawatt-uploader-settings)
- [Monitoring](#monitoring)

## The problem

VictoriaMetrics [accepts InfluxDB line-protocol **writes**](https://docs.victoriametrics.com/victoriametrics/integrations/influxdb/)
natively, so pointing the IotaWatt's InfluxDB v1 uploader at it appears to work. But when the
uploader starts (after a reboot, a power cut, a config save), it asks the server where it left off:

```
POST /query   db=iotawatt&epoch=s&q= SELECT LAST(Hz) FROM iotawatt  WHERE device='iotawatt' AND sensor='frequency'
```

VictoriaMetrics' `/query` is a stub that answers every request with its list of database names
([source, v1.158.0](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/v1.158.0/app/vminsert/main.go)),
so the device never learns a last entry. Per the
[IotaWatt docs](https://docs.iotawatt.com/en/master/influxDB.html), an existing measurement set
resumes from the *"greater of last entry date/time or begin date"*, and a new one with no begin date
starts at the *"current date/time"*. With no last entry and no begin date, every restart
**starts from now** and silently drops the outage window, even though the device still holds that
data in its datalog. (The InfluxDB v2 uploader is worse: VictoriaMetrics answers `/api/v2/query`
with `400 unsupported path requested`.)

## What the shim does

It listens where InfluxDB would (`:8086`) and sits in front of VictoriaMetrics:

| Path | Behaviour |
|---|---|
| `/write` | forwarded verbatim; the upstream status is returned **unchanged** |
| `/query` | a `SELECT LAST(<field>) FROM <measurement> WHERE <tag>='<v>' …` is answered from the last sample VictoriaMetrics holds; anything else is proxied verbatim |
| `/ping` | forwarded verbatim |
| `/metrics` | the shim's own Prometheus counters, served locally |
| anything else | **403**, never forwarded (unless you pass `--proxy-all-paths`; see [Security](#security-who-can-reach-port-8086)) |

`/influx/write` and `/influx/query` are treated exactly like `/write` and `/query`.

Two rules carry the whole design, and both are pinned by `--selftest`:

1. **Never invent a 2xx on `/write`.** The device advances its position on a 2xx. A proxy that
   answers success while the write failed loses that data permanently, and the next resume
   confirms the wrong position. Upstream errors are passed through; an unreachable upstream is a 502.
2. **Never answer `/query` with a timestamp newer than the data the store holds.** The device
   resumes *after* what it is told. Too new skips data permanently; too old only re-sends some
   samples. **Err old, never new.** On any doubt (unparsed query, unknown `epoch`, upstream error,
   no data) it answers "no last entry", which is exactly what you get without the shim.

## Pitfall 1: a bare instant query returns the evaluation time

The obvious way to find the last sample is an instant query: `iotawatt_Hz{…}`, or
`last_over_time(iotawatt_Hz{…}[30d])`, and read the timestamp off the result. **That timestamp is
the query's evaluation time, not the sample's.** Measured: wall clock `1787678492`, real last
sample `1787678440`, and the bare query reported `1787678492`, **52 s in the future**. It grows
without bound once ingestion stalls, which is exactly when a resume happens. The device then skips
that whole window, on every restart, with no error anywhere.

The fix is to ask for the timestamp of the last **raw** sample, with
[`tlast_over_time`](https://docs.victoriametrics.com/victoriametrics/metricsql/#tlast_over_time):

```
tlast_over_time(<selector>[30d])
```

⚠ `tlast_over_time` is **MetricsQL, so VictoriaMetrics only**. Prometheus's equivalent is
[`ts_of_last_over_time`](https://prometheus.io/docs/prometheus/latest/querying/functions/), which is
experimental and needs `--enable-feature=promql-experimental-functions` (added in Prometheus 3.x;
check its changelog for the exact release).

## Pitfall 2: `timestamp(last_over_time(...))` looks right and is usually right

It is the obvious fix for Pitfall 1, and this shim used it until December 2026. It returns the
query's **evaluation grid point** (5 minutes by default), not the sample's time. Most of the time
that point is older than the data, so the answer is a few minutes stale and costs duplicates. But
when a grid boundary passes while the device's bursty uploads are lagging, the grid point lands
**after** the last sample. Measured against VictoriaMetrics' raw export over 142 readings: it was
newer than the data by up to **25 s**, and it happened in both runs I made. A restart in that
window skips those seconds.

## Pitfall 3: `&step=` looks like free precision

With a fine `step` the grid point from Pitfall 2 tracks *now*, so the answer goes into the future
whenever an upload burst lags (measured: 25 s). This was deployed, measured unsafe, and reverted the
same hour. The shim passes no `step`, and its self-test pins that.

## What the fix costs

VictoriaMetrics hides samples newer than about 30 s from queries near "now" (the
`-search.latencyOffset` flag in the
[single-node docs](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/)),
so `tlast_over_time` reads 0–25 s older than the newest raw sample (measured). The device re-sends
those few samples after a restart. VictoriaMetrics'
[deduplication](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#deduplication)
is off by default (`-dedup.minScrapeInterval` unset), and then you keep them: expect up to about
five duplicate samples per series per restart at a 5 s upload interval.

## Security: who can reach port 8086

The shim has **no authentication** and listens on all interfaces by default. It has two modes:

- **Strict (the default).** Only the paths the IotaWatt uploader uses are forwarded: `/write`,
  `/query` and `/ping` (plus their `/influx/` forms). Any other path gets a 403 and never reaches
  VictoriaMetrics, so its admin and delete endpoints are not reachable through the shim. Anyone who
  can reach `:8086` can still write arbitrary data and run queries, because that is what `/write`
  and `/query` do.
- **`--proxy-all-paths`.** Every path is forwarded unchanged, so anyone who can reach `:8086` can
  use VictoriaMetrics' whole HTTP API through it, including deleting series unless VictoriaMetrics
  protects those endpoints. The shim logs a warning at start-up in this mode. Use it only if
  something besides the IotaWatt needs other endpoints through this port.

In either mode:

- run it where only the IotaWatt can reach it (a firewall rule allowing just the device's address
  to port 8086), or set `--listen` to the one interface the IotaWatt uses, and
- protect VictoriaMetrics' admin endpoints (`-deleteAuthKey` and related flags in the
  [single-node docs](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/)).

## Install

Python 3, standard library only. One file. The self-test was last run on 3.15; older versions are
untested (it needs at least 3.7 for `ThreadingHTTPServer`). CI runs the self-test on every push
across several Python versions; see the repo's Actions tab.

```sh
python3 iotawatt-shim.py --version
python3 iotawatt-shim.py --selftest          # needs no network beyond loopback
python3 iotawatt-shim.py --upstream http://127.0.0.1:8428
```

| Option | Env | Default |
|---|---|---|
| `--listen` | `SHIM_LISTEN` | `0.0.0.0` |
| `--port` | `SHIM_PORT` | `8086` |
| `--upstream` | `SHIM_UPSTREAM` | `http://127.0.0.1:8428` |
| `--lookback` | `SHIM_LOOKBACK` | `30d` (an outage longer than this restarts from now) |
| `--timeout` | | `20` s |
| `--proxy-all-paths` | | off: only `/write`, `/query`, `/ping` are forwarded |

Logs are one JSON object per line on stdout. Nothing in it assumes a particular supervisor; an
example systemd unit follows.

## Run it under systemd

[`iotawatt-shim.service`](iotawatt-shim.service) is an example unit: a dedicated unprivileged user,
`Restart=always`, and a hardening block. On a Debian-like host:

```sh
sudo install -m 0755 iotawatt-shim.py /usr/local/bin/iotawatt-shim.py
sudo useradd --system --no-create-home --shell /usr/sbin/nologin iotawatt-shim
sudo install -m 0644 iotawatt-shim.service /etc/systemd/system/
# edit --upstream (and --listen/--port) in the unit if your VictoriaMetrics is elsewhere
sudo systemctl daemon-reload
sudo systemctl enable --now iotawatt-shim
journalctl -u iotawatt-shim -f            # expect a {"event": "listening", ...} line
```

`Restart=always` is safe: a shim that is down refuses writes, so the IotaWatt holds its position and
backfills when it is back. Keep `PrivateTmp=true` if you keep `ProtectSystem=strict`, which makes
`/tmp` read-only.

## IotaWatt uploader settings

In the IotaWatt's [InfluxDB v1 uploader](https://docs.iotawatt.com/en/master/influxDB.html): server
`http://<shim-host>:8086`, database e.g. `iotawatt`. VictoriaMetrics names each series
`<measurement>_<field>`, so the IotaWatt defaults (measurement `$name`, field-key `value`) give one
metric name per channel. A shape that queries well:

| Setting | Value | Result |
|---|---|---|
| measurement | `iotawatt` | |
| field-key | `$units` | `iotawatt_Watts`, `iotawatt_Volts` (`$units` renders capitalised) |
| tag | `sensor=$name` | `iotawatt_Watts{sensor="hvac"}` |

The shim works with any shape, because it translates the device's own `SELECT LAST(...)` back into
the matching series. Decide before data lands: renaming later is a migration.

## Monitoring

`/metrics` exposes `iotawatt_shim_writes_forwarded_total`, `iotawatt_shim_write_errors_total{code}`,
`iotawatt_shim_resume_queries_total`, `iotawatt_shim_requests_total{method,path}` and
`iotawatt_shim_start_time_seconds`. A rising error count, or forwarded writes that stop increasing,
is the data path telling you it is broken. Without them, a dead path and a quiet one look the same.
In `requests_total`, any path the shim does not know is counted as `path="other"`, so a client
probing random URLs cannot create a new series for each one.
