import pytest

from processing.spark.connectors.s3a import (
    build_s3a_path,
    get_s3a_config,
    parse_boolean,
)


@pytest.fixture
def credentials(monkeypatch):
    monkeypatch.setenv(
        "AWS_ACCESS_KEY_ID",
        "test_access_key",
    )
    monkeypatch.setenv(
        "AWS_SECRET_ACCESS_KEY",
        "test_secret_key",
    )


def test_default_endpoint(credentials, monkeypatch):
    monkeypatch.delenv(
        "SPARK_S3_ENDPOINT",
        raising=False,
    )

    config = get_s3a_config()

    assert config.endpoint == "http://minio:9000"


def test_custom_endpoint(credentials, monkeypatch):
    monkeypatch.setenv(
        "SPARK_S3_ENDPOINT",
        "http://storage:9000",
    )

    config = get_s3a_config()

    assert config.endpoint == "http://storage:9000"


def test_missing_credentials(monkeypatch):
    monkeypatch.delenv(
        "AWS_ACCESS_KEY_ID",
        raising=False,
    )
    monkeypatch.delenv(
        "AWS_SECRET_ACCESS_KEY",
        raising=False,
    )

    with pytest.raises(RuntimeError):
        get_s3a_config()


def test_hadoop_filesystem(credentials):
    config = get_s3a_config()

    options = config.hadoop_options()

    assert options["fs.s3a.impl"] == ("org.apache.hadoop.fs.s3a.S3AFileSystem")


def test_credentials_provider(credentials):
    config = get_s3a_config()

    options = config.hadoop_options()

    assert options["fs.s3a.aws.credentials.provider"] == (
        "com.amazonaws.auth.EnvironmentVariableCredentialsProvider"
    )


def test_credentials_not_exposed(credentials):
    config = get_s3a_config()

    assert "test_secret_key" not in repr(config)
    assert "test_access_key" not in repr(config)


@pytest.mark.parametrize(
    "value,expected",
    [
        ("true", True),
        ("TRUE", True),
        ("false", False),
        ("FALSE", False),
        (" true ", True),
    ],
)
def test_boolean_configuration(value, expected):
    assert parse_boolean(value) is expected


def test_invalid_boolean():
    with pytest.raises(ValueError):
        parse_boolean("invalid")


def test_s3a_path():
    assert (
        build_s3a_path(
            "nexus-bronze",
            "orders.csv",
        )
        == "s3a://nexus-bronze/orders.csv"
    )


def test_nested_s3a_path():
    assert (
        build_s3a_path(
            "nexus-silver",
            "/spark/orders",
        )
        == "s3a://nexus-silver/spark/orders"
    )


def test_bucket_root():
    assert build_s3a_path("nexus-bronze") == "s3a://nexus-bronze/"


@pytest.mark.parametrize(
    "bucket",
    ["", "invalid/bucket", "s3://bucket"],
)
def test_invalid_bucket(bucket):
    with pytest.raises(ValueError):
        build_s3a_path(bucket)


def test_invalid_connection_limit(
    credentials,
    monkeypatch,
):
    monkeypatch.setenv(
        "SPARK_S3_CONNECTION_MAXIMUM",
        "0",
    )

    with pytest.raises(ValueError):
        get_s3a_config()


def test_invalid_thread_limit(
    credentials,
    monkeypatch,
):
    monkeypatch.setenv(
        "SPARK_S3_THREADS_MAX",
        "-1",
    )

    with pytest.raises(ValueError):
        get_s3a_config()
