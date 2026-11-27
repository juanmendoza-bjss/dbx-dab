import pytest

from insurance_etl.config.settings import RuntimeSettings


def test_runtime_settings_load_defaults(runtime_values):
    settings = RuntimeSettings.from_mapping(runtime_values, cosmos_credential="secret")

    assert settings.source.catalog == "source"
    assert settings.control.watermark_fqn == "control.ops.watermark"
    assert settings.control.sanitization_fqn == "control.ops.insurance_cosmos_sanitizations"
    assert settings.cosmos.max_concurrency == 32
    assert settings.cosmos.credential == "secret"


@pytest.mark.parametrize(
    "name",
    [
        "pipeline_name",
        "source_catalog",
        "source_schema",
        "combined_source_schema",
        "personal_vehicle_table",
        "fleet_vehicle_table",
        "policy_table",
        "clu_category_table",
        "class_of_use_table",
        "policy_holder_table",
        "personal_named_driver_table",
        "fleet_named_driver_table",
        "customer_organisation_table",
        "customer_org_relation_table",
        "nav_insurer_family_table",
        "control_catalog",
        "control_schema",
        "watermark_table",
        "upload_audit_table",
        "cosmos_endpoint",
        "cosmos_database",
        "cosmos_container",
    ],
)
def test_blank_required_values_are_rejected(runtime_values, name):
    values = runtime_values.copy()
    values[name] = "  "

    with pytest.raises(ValueError, match=name):
        RuntimeSettings.from_mapping(values, cosmos_credential="secret")


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("cosmos_write_partitions", "0"),
        ("cosmos_max_concurrency", "-1"),
        ("cosmos_operation_buffer", "0"),
        ("cosmos_retry_total", "not-an-int"),
    ],
)
def test_invalid_numeric_settings_are_rejected(runtime_values, name, value):
    values = runtime_values.copy()
    values[name] = value

    with pytest.raises(ValueError, match=name):
        RuntimeSettings.from_mapping(values, cosmos_credential="secret")


def test_explicit_numeric_overrides_are_loaded(runtime_values):
    values = runtime_values.copy()
    values.update(
        {
            "cosmos_write_partitions": "2",
            "cosmos_max_concurrency": "3",
            "cosmos_operation_buffer": "4",
            "cosmos_retry_total": "5",
        }
    )

    settings = RuntimeSettings.from_mapping(values, cosmos_credential="secret")

    assert settings.cosmos.write_partitions == 2
    assert settings.cosmos.max_concurrency == 3
    assert settings.cosmos.operation_buffer == 4
    assert settings.cosmos.retry_total == 5


def test_sanitization_table_uses_default_when_omitted(runtime_values):
    values = runtime_values.copy()
    values.pop("sanitization_table")

    settings = RuntimeSettings.from_mapping(
        values,
        cosmos_credential="secret",
    )

    assert settings.control.sanitization_fqn == (
        "control.ops.insurance_cosmos_sanitizations"
    )


def test_source_sql_parameters_include_every_source_table(runtime_values):
    settings = RuntimeSettings.from_mapping(runtime_values, cosmos_credential="secret")

    assert settings.source.sql_parameters() == {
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
    }
