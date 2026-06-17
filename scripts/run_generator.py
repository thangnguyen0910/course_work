from pathlib import Path
import argparse
import sys
import json

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.ingestion.generator.run import generate_all


def main() -> None:

    parser = argparse.ArgumentParser(description="Generate the ad-recommendation dataset")
    parser.add_argument(
        "-config",
        default=str(ROOT / "config" / "generator_config.yaml"),
        help="Path to the generator configuration file",
    )

    parser.add_argument(
        "--no-fresh",
        action="store_true",
        help="Do not generate fresh dataset",
    )

    args = parser.parse_args()
    summary = generate_all(args.config, fresh = not args.no_fresh)

    print("======================================================")
    print("======================================================")
    print("Generate raw data complete")
    print("======================================================")
    print("======================================================")
    print(json.dumps(summary, indent=4, default=str))

if __name__ == "__main__":
    main()
