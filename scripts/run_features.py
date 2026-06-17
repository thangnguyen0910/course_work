from pathlib import Path

import argparse
import sys
import json

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.config import GeneratorConfig
from src.features.run import run_features
from src.storage.lakehouse import RunLogger

def main() -> None:
    parser = argparse.ArgumentParser(description="Build ML feature tables from raw interaction data")
    parser.add_argument(
        "-config",
        default=str(ROOT / "config" / "generator_config.yaml"),
        help="Path to the generator configuration file",
    )
    args = parser.parse_args()

    cfg = GeneratorConfig.load(args.config)
    logger = RunLogger(cfg.output_dir)
    summary = run_features(cfg, logger)

    print("======================================================")
    print("online feature build complete")
    print("======================================================")
    print(json.dumps(summary, indent=4, default=str))


if __name__ == "__main__":
    main()
