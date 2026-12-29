"""Build output/dashboard.html from the results of this run."""
import base64, io, json

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

import config


def img(fig):
    buf = io.BytesIO()
    fig.tight_layout()
    fig.savefig(buf, format="png", dpi=130)
    plt.close(fig)
    return f'<img src="data:image/png;base64,{base64.b64encode(buf.getvalue()).decode()}">'


def bar(labels, values, title, ylabel, log=False):
    fig, ax = plt.subplots(figsize=(8, 3.6))
    bars = ax.bar(labels, values, color="#2f6db0")
    ax.bar_label(bars, labels=[f"{v:,.10g}" for v in values])
    ax.set(title=title, ylabel=ylabel)
    if log:
        ax.set_yscale("log")
    ax.margins(y=0.15)
    return img(fig)


def main():
    s = json.loads((config.OUTPUT / "stream_stats.json").read_text())
    kpi = pd.read_csv(config.OUTPUT / "tower_kpis.csv", parse_dates=["hour"])
    tiers = pd.read_csv(config.OUTPUT / "tier_audit.csv")

    charts = [bar(["Raw", "Valid", "On time", "Deduplicated"],
                  [s["raw"], s["raw"] - s["invalid"], s["raw"] - s["invalid"] - s["too_late"], s["clean"]],
                  "Live stream: records left after each stage", "records")]

    hourly = kpi.groupby("hour")[["voice_seconds"]].sum() / 3600
    hourly = hourly[hourly.index >= pd.Timestamp(config.REFERENCE_DATE) - pd.Timedelta(days=2)]
    fig, ax = plt.subplots(figsize=(8, 3.6))
    ax.plot(hourly.index, hourly["voice_seconds"], color="#2f6db0")
    ax.set(title="Network traffic per hour (last 48 h)", ylabel="Erlangs")
    fig.autofmt_xdate()
    charts.append(img(fig))

    charts.append(bar(tiers["tier"], tiers["rows"], "Records held in each tier", "records"))
    charts.append(bar(tiers["tier"], tiers["usd_per_tb_month"], "List price per tier (from report)",
                      "$ per TB per month", log=True))

    towers = kpi.groupby("cell_tower_id")[["attempts", "answered", "dropped", "voice_seconds"]].sum()
    towers["ASR %"] = (towers["answered"] / towers["attempts"] * 100).round(2)
    towers["Drop %"] = (towers["dropped"] / towers["answered"] * 100).round(2)
    worst = towers.sort_values("Drop %", ascending=False).head(10)[["attempts", "ASR %", "Drop %"]]

    cards = "".join(f"<div class=card><b>{v}</b><span>{k}</span></div>" for k, v in [
        ("raw CDRs", f"{s['raw']:,}"), ("duplicates removed", f"{s['duplicates']:,}"),
        ("sent to DLQ", f"{s['invalid']:,}"), ("too late", f"{s['too_late']:,}"),
        ("records / sec (this machine)", f"{s['records_per_sec']:,}")])
    html = f"""<!doctype html><meta charset="utf-8"><title>CDR dashboard</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>body{{font-family:system-ui,sans-serif;max-width:920px;margin:auto;padding:16px;color:#1c2430;background:#fff}}
.cards{{display:flex;flex-wrap:wrap;gap:10px}}.card{{border:1px solid #d5dce6;border-radius:8px;padding:12px 16px}}
.card b{{display:block;font-size:1.5em}}img{{max-width:100%;margin-top:18px}}
table{{border-collapse:collapse;width:100%}}td,th{{border:1px solid #d5dce6;padding:6px;text-align:right}}</style>
<h1>CDR Ingestion, Aggregation &amp; Lifecycle</h1>
<p>Synthetic data, single-machine Spark run.</p><div class=cards>{cards}</div>
{''.join(charts)}<h2>10 towers with the highest call drop rate</h2>{worst.to_html(border=0)}"""
    (config.OUTPUT / "dashboard.html").write_text(html, encoding="utf-8")
    print(f"[DASHBOARD] {config.OUTPUT / 'dashboard.html'}")


if __name__ == "__main__":
    main()
