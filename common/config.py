from dataclasses import dataclass
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str = "localhost:9092"
    topic_user_events: str = "user-events"
    consumer_group_id: str = "user-events-local-consumer"


@dataclass(frozen=True)
class LakeConfig:
    base_path: Path = PROJECT_ROOT / "data" / "lakehouse"
    checkpoint_path: Path = PROJECT_ROOT / "data" / "checkpoints"

    @property
    def bronze_user_events(self) -> Path:
        return self.base_path / "bronze" / "user_events"

    @property
    def silver_user_events(self) -> Path:
        return self.base_path / "silver" / "user_events"

    @property
    def quarantine_user_events(self) -> Path:
        return self.base_path / "quarantine" / "user_events"

    @property
    def gold_user_event_metrics(self) -> Path:
        return self.base_path / "gold" / "user_event_metrics"


KAFKA_CONFIG = KafkaConfig()
LAKE_CONFIG = LakeConfig()
