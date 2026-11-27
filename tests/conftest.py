from datetime import datetime, timezone

import pytest


@pytest.fixture
def runtime_values():
    return {
        "pipeline_name": "publisher",
        "source_catalog": "source",
        "source_schema": "nav",
        "combined_source_schema": "combined",
        "personal_vehicle_table": "personal",
        "fleet_vehicle_table": "fleet",
        "policy_table": "policy",
        "clu_category_table": "clu",
        "class_of_use_table": "cou",
        "policy_holder_table": "holder",
        "personal_named_driver_table": "pdriver",
        "fleet_named_driver_table": "fdriver",
        "customer_organisation_table": "customerorganisation",
        "customer_org_relation_table": "customerorgrelation",
        "nav_insurer_family_table": "lookupnavinsfamily",
        "control_catalog": "control",
        "control_schema": "ops",
        "watermark_table": "watermark",
        "upload_audit_table": "audit",
        "upload_failure_table": "failure",
        "sanitization_table": "sanitizations",
        "cosmos_endpoint": "https://account.documents.azure.com:443/",
        "cosmos_database": "database",
        "cosmos_container": "container",
    }


@pytest.fixture
def dataset_version():
    return datetime(
        2026,
        9,
        4,
        10,
        20,
        30,
        123456,
        tzinfo=timezone.utc,
    )


@pytest.fixture(scope="session")
def spark_session():
    pytest.importorskip("databricks.connect")
    from databricks.connect import DatabricksSession

    try:
        spark = DatabricksSession.builder.serverless().getOrCreate()
    except Exception as exc:
        pytest.skip(f"Databricks Connect session is not configured: {exc}")

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    yield spark
