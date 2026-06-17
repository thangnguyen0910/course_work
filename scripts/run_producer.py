from pathlib import Path

import argparse
import json
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.config import GeneratorConfig
from src.storage.lakehouse import RunLogger
from src.streaming.producer import produce_events


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Replay generated stream events onto a Kafka topic"
    )
    parser.add_argument(
        "-config",
        default=str(ROOT / "config" / "generator_config.yaml"),
        help="Path to the generator configuration file",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=None,
        help="Throttle to ~N events/sec (default: send as fast as possible)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Stop after publishing N events",
    )
    args = parser.parse_args()

    cfg = GeneratorConfig.load(args.config)
    logger = RunLogger(cfg.output_dir)
    summary = produce_events(cfg, logger, rate_per_sec=args.rate, limit=args.limit)

    print("======================================================")
    print("kafka producer complete")
    print("======================================================")
    print(json.dumps(summary, indent=4, default=str))


if __name__ == "__main__":
    main()
