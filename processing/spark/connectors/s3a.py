from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class S3AConfig:
    endpoint: str
    region: str
    path_style: bool
    ssl_enabled: bool
    connection_maximum: int
    threads_max: int
    bronze_bucket: str
    silver_bucket: str
    gold_bucket: str
    test_prefix: str

    def hadoop_options(self) -> dict[str, str]:
        return {
            "fs.s3a.impl": ("org.apache.hadoop.fs.s3a.S3AFileSystem"),
            "fs.s3a.endpoint": self.endpoint,
            "fs.s3a.endpoint.region": self.region,
            "fs.s3a.path.style.access": (str(self.path_style).lower()),
            "fs.s3a.connection.ssl.enabled": (str(self.ssl_enabled).lower()),
            "fs.s3a.aws.credentials.provider": (
                "com.amazonaws.auth.EnvironmentVariableCredentialsProvider"
            ),
            "fs.s3a.connection.maximum": (str(self.connection_maximum)),
            "fs.s3a.threads.max": str(self.threads_max),
            "fs.s3a.fast.upload": "true",
            "fs.s3a.fast.upload.buffer": "disk",
            "fs.s3a.fast.upload.active.blocks": "2",
        }


def parse_boolean(value: str) -> bool:
    normalized = value.strip().lower()

    if normalized not in {"true", "false"}:
        raise ValueError(f"Invalid boolean configuration: {value}")

    return normalized == "true"


def get_s3a_config() -> S3AConfig:
    access_key = os.getenv("AWS_ACCESS_KEY_ID")
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY")

    if not access_key or not secret_key:
        raise RuntimeError("S3A credentials are not configured.")

    connection_maximum = int(os.getenv("SPARK_S3_CONNECTION_MAXIMUM", "16"))

    threads_max = int(os.getenv("SPARK_S3_THREADS_MAX", "8"))

    if connection_maximum <= 0 or threads_max <= 0:
        raise ValueError("S3A connection and thread limits must be positive.")

    return S3AConfig(
        endpoint=os.getenv(
            "SPARK_S3_ENDPOINT",
            "http://minio:9000",
        ),
        region=os.getenv(
            "SPARK_S3_REGION",
            "us-east-1",
        ),
        path_style=parse_boolean(os.getenv("SPARK_S3_PATH_STYLE", "true")),
        ssl_enabled=parse_boolean(os.getenv("SPARK_S3_SSL_ENABLED", "false")),
        connection_maximum=connection_maximum,
        threads_max=threads_max,
        bronze_bucket=os.getenv(
            "MINIO_BRONZE_BUCKET",
            "nexus-bronze",
        ),
        silver_bucket=os.getenv(
            "MINIO_SILVER_BUCKET",
            "nexus-silver",
        ),
        gold_bucket=os.getenv(
            "MINIO_GOLD_BUCKET",
            "nexus-gold",
        ),
        test_prefix=os.getenv(
            "SPARK_S3_TEST_PREFIX",
            "spark-tests",
        ).strip("/"),
    )


def build_s3a_path(
    bucket: str,
    object_key: str = "",
) -> str:
    bucket = bucket.strip()

    if not bucket or "/" in bucket or ":" in bucket:
        raise ValueError("Invalid S3 bucket name.")

    object_key = object_key.lstrip("/")

    return f"s3a://{bucket}/{object_key}"
