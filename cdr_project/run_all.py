"""Run the whole project and check the results against what was injected."""
import argparse, json, shutil

import pandas as pd

import config
import generate_cdrs


def main(records):
    truth = generate_cdrs.main(records)          # also clears data/ from earlier runs
    shutil.rmtree(config.OUTPUT, ignore_errors=True)
    config.OUTPUT.mkdir()
    import ingest_stream, backfill_history, aggregate_kpis, lifecycle_manager, dashboard
    stream = ingest_stream.main()
    history = backfill_history.main()
    aggregate_kpis.main()
    tiers = lifecycle_manager.main()
    dashboard.main()

    print("\n=== VERIFICATION (measured vs injected) ===")
    ok = True
    for name, got in [("stream", stream), ("history", history)]:
        for key, want in truth[name].items():
            match = got[key] == want
            ok &= match
            print(f"{name:<8}{key:<11}expected {want:>8,}  got {got[key]:>8,}  {'OK' if match else 'MISMATCH'}")
    total = truth["stream"]["clean"] + truth["history"]["clean"]
    kept = sum(t["rows"] for t in tiers)
    ok &= kept == total
    print(f"rows across all tiers: expected {total:,}  got {kept:,}  {'OK' if kept == total else 'MISMATCH'}")
    for label, file, column in [("calls in tower KPIs", "tower_kpis", "attempts"),
                                ("calls in billing", "subscriber_billing", "calls")]:
        got = int(pd.read_csv(config.OUTPUT / f"{file}.csv")[column].sum())
        ok &= got == total
        print(f"{label}: expected {total:,}  got {got:,}  {'OK' if got == total else 'MISMATCH'}")
    print("\nALL CHECKS PASSED" if ok else "\nSOME CHECKS FAILED")
    if not ok:
        raise SystemExit(1)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--records", type=int, default=100_000)
    main(p.parse_args().records)
