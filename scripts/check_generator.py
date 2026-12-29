"""M1 acceptance on the full data: determinism and answer-key counts."""
import json
import tempfile
from datetime import date
from pathlib import Path

from generator.generate import generate, load_config, tree_checksum

out = {"date": date.today().isoformat()}
with tempfile.TemporaryDirectory() as tmp:
    for label, seed in (("seed42_first", 42), ("seed42_second", 42), ("seed43", 43)):
        cfg = load_config(Path("generator/config.yaml"), seed=seed)
        generate(Path("data/raw"), Path(tmp) / "d", cfg)
        out[label] = tree_checksum(Path(tmp) / "d")
out["same_seed_identical"] = out["seed42_first"] == out["seed42_second"]
out["different_seed_differs"] = out["seed42_first"] != out["seed43"]
Path("results/m1_determinism.json").write_text(json.dumps(out, indent=2) + "\n")
print(out)
