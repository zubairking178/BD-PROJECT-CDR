"""Create synthetic CDRs with a known number of duplicates, bad rows and late rows."""
import argparse, json, random, shutil, uuid
from datetime import date, datetime, time, timedelta

import config

HISTORY_AGES = [10, 25, 45, 90, 150, 200, 300, 400, 900, 1800]   # days before REFERENCE_DATE
CAUSES, WEIGHTS = ["NORMAL", "NO_ANSWER", "BUSY", "DROPPED"], [80, 10, 6, 4]
BAD = ["bad_msisdn", "negative_duration", "unknown_tower", "missing_called", "bad_uuid"]


def new_uuid(rng):
    return str(uuid.UUID(int=rng.getrandbits(128), version=4))


def make_cdr(rng, subscribers, start):
    cause = rng.choices(CAUSES, WEIGHTS)[0]
    duration = 0 if cause in ("NO_ANSWER", "BUSY") else min(int(rng.expovariate(1 / 110)) + 1, 86400)
    return {
        "cdr_id": new_uuid(rng),
        "calling_msisdn": rng.choice(subscribers),
        "called_msisdn": rng.choice(subscribers),
        "call_start_utc": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "duration_sec": duration,
        "cell_tower_id": rng.choice(config.TOWERS),
        "cause_code": cause,
    }


def corrupt(rec, kind):
    rec = dict(rec)
    field, value = {
        "bad_msisdn": ("calling_msisdn", "ABC123"),
        "negative_duration": ("duration_sec", -5),
        "unknown_tower": ("cell_tower_id", "XXX-999"),
        "missing_called": ("called_msisdn", None),
        "bad_uuid": ("cdr_id", "not-a-uuid"),
    }[kind]
    rec[field] = value
    return rec


def unique_cdrs(rng, subscribers, n, begin, seconds, seen):
    """n records with unique dedup keys, ordered by event time."""
    out = []
    while len(out) < n:
        r = make_cdr(rng, subscribers, begin + timedelta(seconds=rng.randrange(seconds)))
        key = (r["calling_msisdn"], r["call_start_utc"], r["cell_tower_id"])
        if key not in seen:
            seen.add(key)
            out.append(r)
    return sorted(out, key=lambda r: r["call_start_utc"])


def write(path, records):
    path.write_text("".join(json.dumps(r) + "\n" for r in records))


def main(records=100_000, files=10, seed=42):
    rng = random.Random(seed)
    shutil.rmtree(config.DATA, ignore_errors=True)
    config.LANDING.mkdir(parents=True)
    config.HISTORY.mkdir(parents=True)
    subscribers = [f"+91{rng.randrange(6_000_000_000, 9_999_999_999)}" for _ in range(5000)]
    today = datetime.combine(date.fromisoformat(config.REFERENCE_DATE), time())
    seen = set()

    # Live stream: the last 48 hours, split into files that arrive in time order.
    clean = unique_cdrs(rng, subscribers, records, today - timedelta(days=2), 2 * 86400, seen)
    size = -(-records // files)
    chunks = [clean[i:i + size] for i in range(0, records, size)]
    n_dup, n_bad = int(records * 0.045), max(len(BAD), int(records * 0.004))
    batches = [list(c) for c in chunks]
    for _ in range(n_dup):                      # switch retries: same record sent again
        i = rng.randrange(len(chunks))
        batches[i].append(dict(rng.choice(chunks[i])))
    for k in range(n_bad):
        i = rng.randrange(len(chunks))
        batches[i].append(corrupt(rng.choice(chunks[i]), BAD[k % len(BAD)]))
    # Rows more than 24 h behind the newest event: the watermark must drop them.
    late = unique_cdrs(rng, subscribers, 50, today - timedelta(days=5), 86400, seen)
    batches[-1].extend(late)
    for i, batch in enumerate(batches):
        rng.shuffle(batch)
        write(config.LANDING / f"cdr_{i:03d}.json", batch)

    # History: older days, so every storage tier receives data.
    per_day = max(200, records // 50)
    hist_dups = hist_bad = 0
    for age in HISTORY_AGES:
        day = unique_cdrs(rng, subscribers, per_day, today - timedelta(days=age), 86400, seen)
        dups = [dict(rng.choice(day)) for _ in range(int(per_day * 0.045))]
        bad = [corrupt(rng.choice(day), BAD[k % len(BAD)]) for k in range(len(BAD))]
        hist_dups, hist_bad = hist_dups + len(dups), hist_bad + len(bad)
        write(config.HISTORY / f"history_{age:04d}d.json", day + dups + bad)

    truth = {
        "stream": {"raw": records + n_dup + n_bad + len(late), "invalid": n_bad,
                   "duplicates": n_dup, "too_late": len(late), "clean": records},
        "history": {"raw": per_day * len(HISTORY_AGES) + hist_dups + hist_bad,
                    "invalid": hist_bad, "duplicates": hist_dups,
                    "clean": per_day * len(HISTORY_AGES)},
    }
    config.TRUTH.write_text(json.dumps(truth, indent=2))
    print(f"Generated {truth['stream']['raw']:,} live and {truth['history']['raw']:,} historical CDRs")
    return truth


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--records", type=int, default=100_000, help="unique live CDRs")
    p.add_argument("--files", type=int, default=10)
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    main(a.records, a.files, a.seed)
