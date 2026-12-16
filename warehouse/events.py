"""Versioned Kafka payload shared by both ends of the stream."""

import os
from typing import Literal
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, JsonValue


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    schema_version: Literal[1]
    event_id: UUID
    user_id: UUID
    session_id: str = Field(min_length=1, max_length=256)
    event_name: str = Field(min_length=1, max_length=128)
    occurred_at: AwareDatetime
    properties: dict[str, JsonValue] = Field(default_factory=dict)


def broker_config():
    protocol = os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    config = {
        "bootstrap_servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        "security_protocol": protocol,
    }
    if protocol in ("SSL", "SASL_SSL") and os.getenv("KAFKA_SSL_CAFILE"):
        config["ssl_cafile"] = os.environ["KAFKA_SSL_CAFILE"]
    if protocol == "SASL_SSL":
        config.update(
            sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "PLAIN"),
            sasl_plain_username=os.environ["KAFKA_USERNAME"],
            sasl_plain_password=os.environ["KAFKA_PASSWORD"],
        )
    elif protocol not in ("SSL", "PLAINTEXT"):
        raise ValueError("Unsupported broker security protocol")
    return config
