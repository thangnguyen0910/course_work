from pathlib import Path

import argparse
import json
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.config import GeneratorConfig
from src.storage.cleanup import cleanup_pipeline_artifacts


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Remove all pipeline-generated data (raw, stream, lakehouse, reports)"
    )
    parser.add_argument(
        "-config",
        default=str(ROOT / "config" / "generator_config.yaml"),
        help="Path to the generator configuration file",
    )
    parser.add_argument(
        "--clickhouse",
        action="store_true",
        help="Also truncate ClickHouse feature tables (when clickhouse.enabled in config)",
    )
    args = parser.parse_args()

    cfg = GeneratorConfig.load(args.config)
    summary = cleanup_pipeline_artifacts(
        cfg,
        clickhouse=args.clickhouse,
        extra_dirs=(ROOT / "scripts" / "data",),
    )

    print("======================================================")
    print("Pipeline data cleanup complete")
    print("======================================================")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
