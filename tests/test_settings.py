from __future__ import annotations

import pytest

from insurance_etl.config.settings import RuntimeSettings


def valid_values() -> dict[str, str]:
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
        # "watermark_table_location": "abfss://container/path/watermark",
        # "upload_audit_table_location": "abfss://container/path/audit",
        "cosmos_endpoint": "https://account.documents.azure.com:443/",
        "cosmos_database": "database",
        "cosmos_container": "container",
    }


def test_runtime_settings_load_defaults() -> None:
    settings = RuntimeSettings.from_mapping(valid_values(), cosmos_credential="secret")

    assert settings.source.catalog == "source"
    assert settings.control.watermark_fqn == "control.ops.watermark"
    assert settings.cosmos.max_concurrency == 32
    assert settings.cosmos.credential == "secret"


def test_missing_required_value_fails_clearly() -> None:
    values = valid_values()
    values["source_catalog"] = ""

    with pytest.raises(ValueError, match="source_catalog"):
        RuntimeSettings.from_mapping(values, cosmos_credential="secret")


def test_non_positive_concurrency_is_rejected() -> None:
    values = valid_values()
    values["cosmos_max_concurrency"] = "0"

    with pytest.raises(ValueError, match="cosmos_max_concurrency"):
        RuntimeSettings.from_mapping(values, cosmos_credential="secret")
