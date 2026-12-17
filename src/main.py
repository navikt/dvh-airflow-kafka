import json
import logging
import traceback
import os
from pathlib import Path
from typing import Text
import yaml

from .mapping import Mapping
from .transform import Transform
from .kafka_source import KafkaSource, ProcessSummary
from .oracle_target import OracleTarget
from .config import set_secrets_as_envs, SecretConfig


def kafka_to_oracle_etl_mapping(config: Text):
    config = yaml.safe_load(stream=config)
    source = KafkaSource(config["source"])
    target = OracleTarget(config["target"])
    transform = Transform(config["transform"])
    return Mapping(source, target, transform)

def write_to_xcom(process_summary: ProcessSummary) -> None:
    if os.environ["ENVIRONMENT"] != "TEST":
        target_path = os.environ.get("XCOM_TARGET_PATH", "/airflow/xcom/return.json")
        if not target_path:
            logging.info("Skipping xcom output")
            return

        target_path = Path(target_path)
        target_path.parent.mkdir(parents=True, exist_ok=True)

        with target_path.open("w") as xcom:
            xcom.write(
                json.dumps(dict(
                    event_count=process_summary.event_count,
                    data_count=process_summary.data_count,
                    written_to_db_count=process_summary.written_to_db_count,
                    committed_to_producer_count=process_summary.committed_to_producer_count,
                    error_count=process_summary.error_count,
                    empty_count=process_summary.empty_count,
                    non_empty_count=process_summary.non_empty_count
                ))
            )

def load_secrets():
    project_secret_path = os.environ.get("PROJECT_SECRET_PATH", None)
    if project_secret_path:
        set_secrets_as_envs()
    else:
        config = SecretConfig(
            source_secret_path=os.environ["SOURCE_SECRET_PATH"],
            target_secret_path=os.environ["TARGET_SECRET_PATH"],
        )
        config.load_secrets_to_env()


def main() -> None:
    """Main consumer thread"""
    if "APP_LOG_LEVEL" in os.environ and "LOG_LEVEL" in os.environ:
        # Workaround for union overwriting LOG_LEVEL to a number, which breaks logging.basicConfig
        # Union tasks have to set APP_LOG_LEVEL instead of LOG_LEVEL to avoid this issue.
        log_level = os.environ["APP_LOG_LEVEL"]
    else:
        log_level = os.getenv("APP_LOG_LEVEL", os.getenv("LOG_LEVEL", "INFO"))

    logging.basicConfig(
        format='{"msg":"%(message)s", "time":"%(asctime)s", "level":"%(levelname)s"}',
        force=True,
        level=log_level,
    )
    load_secrets()

    logging.info("Starting Kafka to Oracle ETL")
    try:
        # run_arguments()
        if not os.getenv("ENVIRONMENT"):
            os.environ["ENVIRONMENT"] = "NOT_LOCAL"

        if "CONSUMER_CONFIG_PATH" in os.environ:
            consumer_config = Path(os.environ["CONSUMER_CONFIG_PATH"]).resolve().read_text(encoding="utf-8")
        else:
            consumer_config = os.environ["CONSUMER_CONFIG"]

        process_summary = kafka_to_oracle_etl_mapping(consumer_config).run()

        write_to_xcom(process_summary)
        if process_summary.error_count > 0 and os.getenv("FAIL_ON_NON_CRITICAL_ERROR", "false").lower() == "true":
            raise Exception(f"Finished with {process_summary.error_count} non-critical errors")

    except Exception as ex:
        if os.getenv("CONSUMER_LOG_LEVEL") == "debug":
            error_text = traceback.format_exc()
        else:
            trace = []
            tb = ex.__traceback__
            while tb is not None:
                trace.append(
                    str(tb.tb_frame.f_code.co_filename)
                    + " "
                    + str(tb.tb_frame.f_code.co_name)
                    + " "
                    + str(tb.tb_lineno)
                )
                tb = tb.tb_next
            error_text = str(type(ex).__name__) + "\n" + "\n".join(trace)
        logging.error(error_text.replace("\n", " "))
        raise Exception("something went wrong")


if __name__ == "__main__":
    main()
