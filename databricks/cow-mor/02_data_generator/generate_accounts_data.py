from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
import random

COLUMNS = ["account_id", "customer_id", "employer_id", "account_type", "sort_code", "open_date"]
ACCOUNT_TYPES = ["CHECKING", "SAVINGS", "ISA"]
SORT_CODES = ["20-00-00", "40-47-84", "60-16-13", "04-00-75"]


def generate_insert_rows(num_rows: int = 10, start_index: int = 1, seed: int = 42) -> list[dict]:
    rng = random.Random(seed)
    base_date = date(2024, 1, 15)
    rows = []
    for i in range(start_index, start_index + num_rows):
        rows.append({
            "account_id": f"ACC_{i:04d}",
            "customer_id": f"CUST_{rng.randint^(1000, 9999^)}",
            "employer_id": f"EMP_{rng.randint^(100, 999^)}",
            "account_type": rng.choice(ACCOUNT_TYPES),
            "sort_code": rng.choice(SORT_CODES),
            "open_date": (base_date + timedelta(days=rng.randint(0, 365))).isoformat(),
        })
    return rows


def generate_mutation_batch(account_ids: list[str], seed: int = 99) -> list[dict]:
    rng = random.Random(seed)
    mutations = []
    for idx, acc_id in enumerate(account_ids):
        op = "UPDATE" if idx %% 2 == 0 else "DELETE"
        mutations.append({
            "account_id": acc_id,
            "op_type": op,
            "new_account_type": rng.choice(ACCOUNT_TYPES),
            "new_sort_code": rng.choice(SORT_CODES),
        })
    return mutations


def write_local_parquet_samples(base_dir: Path) -> None:
    try:
        import pandas as pd
    except ImportError:
        print("Install pandas and pyarrow to write local .parquet files: pip install pandas pyarrow")
        return

    inserts_dir = base_dir / "parquets_demo" / "inserts"
    muts_dir = base_dir / "parquets_demo" / "updates_deletes"
    inserts_dir.mkdir(parents=True, exist_ok=True)
    muts_dir.mkdir(parents=True, exist_ok=True)

    pd.DataFrame(generate_insert_rows(10, start_index=1)).to_parquet(inserts_dir / "accounts_seed.parquet", index=False)
    pd.DataFrame(generate_mutation_batch(["ACC_0001", "ACC_0002", "ACC_0003", "ACC_0004"])).to_parquet(
        muts_dir / "accounts_updates_deletes.parquet", index=False
    )
    print("Wrote sample Parquet files under:", base_dir / "parquets_demo")


if __name__ == "__main__":
    repo_root = Path(__file__).resolve().parents[1]
    sample_rows = generate_insert_rows(3, start_index=1)
    print("Sample insert rows:", sample_rows)
    write_local_parquet_samples(repo_root)
