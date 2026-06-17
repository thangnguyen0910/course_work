from pathlib import Path

import argparse
import sys
import json

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.orchestration.pipeline import run_orchestration_pipeline

def main() -> None:
    parser = argparse.ArgumentParser(description="Run data lakehouse pipeline")
    parser.add_argument(
        "-config",
        default=str(ROOT / "config" / "generator_config.yaml"),
        help="Path to the generator configuration file",
    )

    args = parser.parse_args()
    summary = run_orchestration_pipeline(args.config)
    print("======================================================")
    print("======================================================")
    print("run lakehouse pipeline complete")
    print("======================================================")
    print("======================================================")
    print(json.dumps(summary, indent=4, default=str))

if __name__ == "__main__":
    main()
