"""Settings shared by every stage. Values follow the activity report."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
LANDING = DATA / "landing"          # raw JSON files for the stream (stand-in for Kafka)
HISTORY = DATA / "history"          # older raw JSON files, loaded in batch
LAKE = DATA / "lake"                # hot / warm / cold / vault
DLQ = DATA / "dlq"
CHECKPOINT = DATA / "checkpoints"
OUTPUT = ROOT / "output"
TRUTH = DATA / "truth.json"         # what the generator injected, used to verify results

REFERENCE_DATE = "2026-12-29"       # "today" for partition age; fixed so runs are repeatable

# (tier name, maximum age in days, price in $ per TB per month) -- report section 3.2
TIERS = [("hot", 30, 180.0), ("warm", 180, 45.0), ("cold", 365, 12.0), ("vault", 7 * 365, 3.5)]

TOWERS = [f"KLB-{i:03d}" for i in range(1, 41)]   # active tower master
RATE_PER_MINUTE = 0.60              # assumed tariff in rupees, for the billing rollup
MSISDN_REGEX = r"^\+?[1-9]\d{7,14}$"
