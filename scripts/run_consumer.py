from pathlib import Path

import argparse
import json
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.config import GeneratorConfig
from src.storage.lakehouse import RunLogger
from src.streaming.consumer import run_consumer


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Consume Kafka events and upsert online features into ClickHouse"
    )
    parser.add_argument(
        "-config",
        default=str(ROOT / "config" / "generator_config.yaml"),
        help="Path to the generator configuration file",
    )
    parser.add_argument(
        "--idle-timeout",
        type=float,
        default=15.0,
        help="Stop after this many seconds without new messages",
    )
    parser.add_argument(
        "--max-messages",
        type=int,
        default=None,
        help="Stop after processing N events",
    )
    args = parser.parse_args()

    cfg = GeneratorConfig.load(args.config)
    logger = RunLogger(cfg.output_dir)
    summary = run_consumer(
        cfg,
        logger,
        idle_timeout_sec=args.idle_timeout,
        max_messages=args.max_messages,
    )

    print("======================================================")
    print("kafka consumer complete")
    print("======================================================")
    print(json.dumps(summary, indent=4, default=str))


if __name__ == "__main__":
    main()
