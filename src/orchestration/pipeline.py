from src.config import GeneratorConfig
from src.storage.lakehouse import RunLogger

from src.ingestion.bronze import run_bronze
from src.transformation.silver import run_silver
from src.transformation.gold import run_gold
from src.features.run import run_features

def run_orchestration_pipeline(config_path: str) -> dict:
    cfg = GeneratorConfig.load(config_path)
    logger = RunLogger(cfg.output_dir)

    run_bronze(cfg, logger)
    silver = run_silver(cfg, logger)
    gold = run_gold(cfg, logger)
    features = run_features(cfg, logger)  # includes ClickHouse publish + DataHub lineage

    all_checks = silver["checks"] + gold["checks"]
    warnings = [
        c for c in all_checks if c.get("severity") == "warn" and c.get("violations")
    ]
    summary = {
        "silver_rows": silver["rows"],
        "gold_fact_rows": gold["fact_rows"],
        "gold_obt_rows": gold["obt_rows"],
        "num_checks_rum": len(all_checks),
        "num_warnings": len(warnings),
        **features,
    }
    return summary

