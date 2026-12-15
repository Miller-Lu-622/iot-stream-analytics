"""Summarise a run from InfluxDB: throughput, latency and detection quality.

    python -m iot_pipeline.report --minutes 5 [--out results.md]

Run it after the pipeline has warmed up (a minute or two), so the window does
not include Spark start-up or detector warm-up.

Recall counts fault episodes that started inside the window (not in its last
30 s, whose alerts may not be written yet), and looks a few minutes past the
window's start for their history and alerts, so an episode that began just
before the window is neither cut short nor counted. Precision counts the
alerts raised inside the window.
"""
from __future__ import annotations

import argparse
import time
from datetime import datetime, timezone

import pandas as pd
from influxdb_client import InfluxDBClient

from iot_pipeline import SITE_EVENT
from iot_pipeline.config import StreamConfig
from iot_pipeline.evaluation import evaluate, evaluate_site_events, evaluate_sites

LOOKBACK_MS = 5 * 60_000


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def query(client: InfluxDBClient, cfg: StreamConfig, measurement: str, start_ms: int, stop_ms: int) -> pd.DataFrame:
    flux = f'''
from(bucket: "{cfg.influx_bucket}")
  |> range(start: {_iso(start_ms)}, stop: {_iso(stop_ms)})
  |> filter(fn: (r) => r._measurement == "{measurement}")
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
  |> group()
'''
    result = client.query_api().query_data_frame(flux, org=cfg.influx_org)
    if isinstance(result, list):
        result = pd.concat(result, ignore_index=True) if result else pd.DataFrame()
    if result.empty:
        return result
    result["time_ms"] = pd.to_datetime(result["_time"], utc=True).astype("int64") // 1_000_000
    return result.drop(columns=[c for c in ("result", "table", "_start", "_stop", "_measurement") if c in result])


def build_report(cfg: StreamConfig, minutes: float, label: str) -> str:
    stop_ms = int(time.time() * 1000)
    start_ms = stop_ms - int(minutes * 60_000)
    with InfluxDBClient(url=cfg.influx_url, token=cfg.influx_token, org=cfg.influx_org, timeout=60_000) as client:
        pipe = query(client, cfg, "pipeline", start_ms, stop_ms)
        progress = query(client, cfg, "spark_progress", start_ms, stop_ms)
        alert_lat = query(client, cfg, "alert_latency", start_ms, stop_ms)
        lookback_ms = start_ms - LOOKBACK_MS
        faults = query(client, cfg, "faults", lookback_ms, stop_ms)
        anomalies = query(client, cfg, "anomalies", lookback_ms, stop_ms)
        ops = query(client, cfg, "ops_alerts", lookback_ms, stop_ms)
        routing = query(client, cfg, "alert_routing", start_ms, stop_ms)

    seconds = (stop_ms - start_ms) / 1000
    out = [f"### {label}", "", f"Window: {_iso(start_ms)} to {_iso(stop_ms)} ({seconds:.0f} s)", ""]

    out += ["| Metric | Value |", "|---|---|"]
    if not pipe.empty and "source" not in pipe:
        pipe["source"] = "kafka"  # runs from before readings were tagged with their source
    if not alert_lat.empty and "source" not in alert_lat:
        alert_lat["source"] = "kafka"
    if not pipe.empty:
        total = int(pipe["records"].sum())
        out.append(f"| Readings processed | {total:,} ({total / seconds:,.0f}/s) |")
        direct = pipe[pipe["source"] == "kafka"]
        if not direct.empty:
            out.append(f"| Event-to-Spark latency p50 (median of batches) | {direct['lat_p50_ms'].median():,.0f} ms |")
            out.append(f"| Event-to-Spark latency p95 (median of batches) | {direct['lat_p95_ms'].median():,.0f} ms |")
            out.append(f"| Event-to-Spark latency p99 (worst batch) | {direct['lat_p99_ms'].max():,.0f} ms |")
            out.append(f"| Producer-to-Kafka p95 (median of batches) | {direct['produce_p95_ms'].median():,.0f} ms |")
        files = pipe[pipe["source"] == "file"]
        if not files.empty:
            n = int(files["records"].sum())
            out.append(f"| Readings via gateway files | {n:,} ({n / max(total, 1):.0%}) |")
            if "upload_p50_ms" in files:
                out.append(f"| Gateway files: event to upload p50 | {files['upload_p50_ms'].median():,.0f} ms |")
            out.append(f"| Gateway files: event to Spark p50 / p95 | {files['lat_p50_ms'].median():,.0f} / "
                       f"{files['lat_p95_ms'].median():,.0f} ms |")
    for source, rows in (alert_lat.groupby("source") if not alert_lat.empty else []):
        label = "" if source == "kafka" else f" ({source})"
        out.append(f"| Alert latency p50{label} (event to InfluxDB, median of batches) | "
                   f"{rows['lat_p50_ms'].median():,.0f} ms |")
        out.append(f"| Alert latency max{label} | {rows['lat_max_ms'].max():,.0f} ms |")
    if not progress.empty:
        for name, rows in progress.groupby("query"):
            out.append(f"| Spark `{name}`: processed rows/s (median) | {rows['processed_rps'].median():,.0f} |")
            out.append(f"| Spark `{name}`: batch duration p95 | {rows['batch_ms'].quantile(0.95):,.0f} ms |")
            if "trigger_load" in rows:
                out.append(f"| Spark `{name}`: trigger load max | {rows['trigger_load'].max():.2f} |")
    out.append("")

    seen_faults = None
    if not faults.empty:
        faults = faults.rename(columns={"time_ms": "first_ms"})
        seen_faults = faults[["device_id", "kind", "fault_id", "first_ms"]]
        starts = faults.groupby("fault_id")["first_ms"].min()
        keep = starts[(starts >= start_ms) & (starts < stop_ms - 30_000)].index
        every_fault = faults
        faults = faults[faults["fault_id"].isin(keep)]
    anomalies = anomalies.rename(columns={"time_ms": "event_ms"}) if not anomalies.empty else anomalies
    if not anomalies.empty:
        anomalies["fault"] = anomalies.get("fault", pd.Series(dtype=str)).fillna("")
        anomalies["fault_id"] = anomalies.get("fault_id", pd.Series(dtype="int64")).fillna(-1).astype("int64")
    result = evaluate(
        faults[["device_id", "kind", "fault_id", "first_ms"]] if not faults.empty else pd.DataFrame(),
        anomalies[["device_id", "kind", "fault", "fault_id", "event_ms"]] if not anomalies.empty else pd.DataFrame(),
        precision_window=(start_ms, stop_ms),
        dropout_faults=seen_faults,
    )
    out += ["| Fault | Episodes | Caught | Recall | Median delay |", "|---|---|---|---|---|"]
    for r in result["per_kind"].itertuples(index=False):
        recall = f"{r.recall:.1%}" if r.recall is not None else "-"
        delay = f"{r.median_delay_s:.1f} s" if r.median_delay_s is not None and not pd.isna(r.median_delay_s) else "-"
        out.append(f"| {r.kind} | {r.episodes} | {r.caught} | {recall} | {delay} |")
    precision = f"{result['precision']:.1%}" if result["precision"] is not None else "-"
    out += ["", f"Alerts: {result['alerts']}, true: {result['true_alerts']}, "
                f"false: {result['false_alerts']}, precision: {precision}", ""]
    if not anomalies.empty and {"device_type", "metric"} <= set(anomalies.columns):
        in_window = anomalies[(anomalies["event_ms"] >= start_ms) & (anomalies["event_ms"] < stop_ms)]
        unlabelled = in_window[(in_window["kind"] != "offline") & (in_window["fault"] == "")]
        if len(unlabelled):
            top = unlabelled.groupby(["device_type", "metric", "kind"]).size().sort_values(ascending=False).head(6)
            out += ["Unlabelled alerts by device type, metric and kind: "
                    + ", ".join(f"{t}/{m}/{k} {n}" for (t, m, k), n in top.items()), ""]

    firing = ops[ops["state"] == "firing"] if not ops.empty else ops
    if not faults.empty and "site" in faults:
        outages = faults.loc[faults["kind"] == "outage", ["site", "first_ms"]]
        site_alerts = (
            firing[firing["check"] == "site_outage"].rename(columns={"subject": "site", "time_ms": "event_ms"})
            if not firing.empty else pd.DataFrame(columns=["site", "event_ms"])
        )
        s = evaluate_sites(outages, site_alerts[["site", "event_ms"]], precision_window=(start_ms, stop_ms))
        if s["outages"] or s["alerts"]:
            recall = f"{s['recall']:.0%}" if s["recall"] is not None else "-"
            prec = f"{s['precision']:.0%}" if s["precision"] is not None else "-"
            out.append(f"Site outages: {s['outages']}, caught {s['caught']} ({recall}); "
                       f"site alerts {s['alerts']}, true {s['true_alerts']} ({prec}).")
        def site_events(rows: pd.DataFrame) -> pd.DataFrame:
            rows = rows[rows["kind"] == SITE_EVENT]
            return rows.groupby("fault_id").agg(site=("site", "first"), first_ms=("first_ms", "min"),
                                                last_ms=("last_ms", "max")).reset_index(drop=True)

        if "last_ms" in faults and (every_fault["kind"] == SITE_EVENT).any():
            events = site_events(faults)
            ev_alerts = (
                firing[firing["check"] == "site_event"].assign(site=lambda d: d["subject"].str.split("/").str[0])
                .rename(columns={"time_ms": "event_ms"})[["site", "event_ms"]]
                if not firing.empty else pd.DataFrame(columns=["site", "event_ms"])
            )
            e = evaluate_site_events(events, ev_alerts, precision_window=(start_ms, stop_ms),
                                     all_events=site_events(every_fault))
            recall = f"{e['recall']:.0%}" if e["recall"] is not None else "-"
            prec = f"{e['precision']:.0%}" if e["precision"] is not None else "-"
            delay = f"{e['median_delay_s']:.0f} s" if e["median_delay_s"] is not None else "-"
            out.append(f"Site events (a metric moving at a whole site): {e['events']}, caught {e['caught']} "
                       f"({recall}), median delay {delay}; site_event alerts {e['alerts']}, "
                       f"true {e['true_alerts']} ({prec}).")
    if not routing.empty:
        sent, held = int(routing["sent"].sum()), int(routing["folded"].sum())
        out.append(f"Device alerts sent to Kafka: {sent:,}; folded into site alerts: {held:,}.")
    if not firing.empty:
        in_window = firing[firing["time_ms"] >= start_ms]
        counts = in_window.groupby("check").size().to_dict()
        out.append("Ops alerts fired: " + (", ".join(f"{k} {v}" for k, v in sorted(counts.items())) or "none") + ".")
    out.append("")
    return "\n".join(out)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--minutes", type=float, default=5)
    parser.add_argument("--label", default="Run summary")
    parser.add_argument("--out", help="Append the markdown report to this file")
    args = parser.parse_args()
    text = build_report(StreamConfig(), args.minutes, args.label)
    print(text)
    if args.out:
        with open(args.out, "a", encoding="utf-8") as handle:
            handle.write(text + "\n")


if __name__ == "__main__":
    main()
