"""Move dt= partitions through Hot -> Warm -> Cold -> Vault by age, then audit them."""
import argparse, csv, hashlib, json, os, shutil, stat
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq

import config

ORDER = [name for name, _, _ in config.TIERS]


def tier_for(age_days):
    for name, max_age, _ in config.TIERS:
        if age_days <= max_age:
            return name
    return "expired"


def partitions(tier):
    return sorted((config.LAKE / tier).glob("dt=*"))


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def compact(src, dst):
    """Merge many small Parquet files into one ZSTD file."""
    table = pa.concat_tables([pq.read_table(f, partitioning=None) for f in sorted(src.glob("*.parquet"))])
    tmp = dst.with_name(dst.name + ".tmp")
    tmp.mkdir(parents=True)
    out = tmp / "part-000.zstd.parquet"
    pq.write_table(table, out, compression="zstd")
    if pq.read_metadata(out).num_rows != table.num_rows:
        raise RuntimeError(f"row count mismatch while compacting {src}")
    tmp.rename(dst)                 # publish only a complete partition
    shutil.rmtree(src)


def lock(partition):
    """Record a checksum and make the files read-only (local stand-in for Object Lock)."""
    manifest = config.LAKE / "vault" / "manifest.json"
    entries = json.loads(manifest.read_text()) if manifest.exists() else {}
    for f in partition.glob("*.parquet"):
        entries[f.relative_to(config.LAKE).as_posix()] = sha256(f)
        os.chmod(f, stat.S_IREAD)
    manifest.write_text(json.dumps(entries, indent=2))


def verify_vault():
    manifest = config.LAKE / "vault" / "manifest.json"
    if not manifest.exists():
        return True
    return all((config.LAKE / p).exists() and sha256(config.LAKE / p) == h
               for p, h in json.loads(manifest.read_text()).items())


def migrate(reference_date, dry_run=False):
    moves = []
    for i, tier in enumerate(ORDER):
        for part in partitions(tier):
            age = (reference_date - date.fromisoformat(part.name[3:])).days
            target = tier_for(age)
            if target == "expired":      # past 7 years: report it, deletion needs sign-off
                moves.append((part.name, tier, "expired (kept)", age))
                continue
            if ORDER.index(target) <= i:
                continue
            moves.append((part.name, tier, target, age))
            if dry_run:
                continue
            dst = config.LAKE / target / part.name
            if dst.exists():
                raise RuntimeError(f"{dst} already exists, refusing to overwrite")
            dst.parent.mkdir(parents=True, exist_ok=True)
            compact(part, dst)
            if target == "vault":
                lock(dst)
    return moves


def audit():
    rows = []
    for name, max_age, price in config.TIERS:
        files = [f for p in partitions(name) for f in p.glob("*.parquet")]
        size = sum(f.stat().st_size for f in files)
        rows.append({"tier": name, "max_age_days": max_age, "partitions": len(partitions(name)),
                     "files": len(files), "rows": sum(pq.read_metadata(f).num_rows for f in files),
                     "bytes": size, "usd_per_tb_month": price})
    return rows


def main(reference=config.REFERENCE_DATE, dry_run=False):
    moves = migrate(date.fromisoformat(reference), dry_run)
    for name, src, dst, age in moves:
        print(f"[TIER]{' (dry run)' if dry_run else ''} {name}  age={age:>4}d  {src} -> {dst}")
    rows = audit()
    print(f"\n{'Tier':<8}{'Partitions':>11}{'Files':>7}{'Rows':>10}{'Size (MB)':>11}")
    for r in rows:
        print(f"{r['tier']:<8}{r['partitions']:>11}{r['files']:>7}{r['rows']:>10,}{r['bytes'] / 1e6:>11.2f}")
    ok = verify_vault()
    print(f"\nVault checksum verification: {'PASS' if ok else 'FAIL'}")
    config.OUTPUT.mkdir(exist_ok=True)
    with open(config.OUTPUT / "tier_audit.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=rows[0].keys())
        w.writeheader()
        w.writerows(rows)
    if not ok:
        raise SystemExit(1)
    return rows


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--reference-date", default=config.REFERENCE_DATE)
    p.add_argument("--dry-run", action="store_true")
    a = p.parse_args()
    main(a.reference_date, a.dry_run)
