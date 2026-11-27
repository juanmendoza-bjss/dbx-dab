from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass


DEFAULT_SANITIZATION_TABLE = "insurance_cosmos_sanitizations"


def _required(values: Mapping[str, str], name: str) -> str:
    value = values.get(name, "").strip()
    if not value:
        raise ValueError(f"Missing required runtime setting: {name}")
    return value


def _positive_int(values: Mapping[str, str], name: str, default: int) -> int:
    raw = values.get(name, "").strip()
    try:
        value = int(raw) if raw else default
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer") from exc
    if value < 1:
        raise ValueError(f"{name} must be greater than zero")
    return value


@dataclass(frozen=True)
class SourceTables:
    catalog: str
    schema: str
    combined_schema: str
    personal_vehicle: str
    fleet_vehicle: str
    policy: str
    clu_category: str
    class_of_use: str
    policy_holder: str
    personal_named_driver: str
    fleet_named_driver: str
    customer_organisation: str
    customer_org_relation: str
    nav_insurer_family: str

    def sql_parameters(self) -> dict[str, str]:
        return {
            "source_catalog": self.catalog,
            "source_schema": self.schema,
            "combined_source_schema": self.combined_schema,
            "personal_vehicle_table": self.personal_vehicle,
            "fleet_vehicle_table": self.fleet_vehicle,
            "policy_table": self.policy,
            "clu_category_table": self.clu_category,
            "class_of_use_table": self.class_of_use,
            "policy_holder_table": self.policy_holder,
            "personal_named_driver_table": self.personal_named_driver,
            "fleet_named_driver_table": self.fleet_named_driver,
            "customer_organisation_table": self.customer_organisation,
            "customer_org_relation_table": self.customer_org_relation,
            "nav_insurer_family_table": self.nav_insurer_family,
        }


@dataclass(frozen=True)
class ControlTables:
    catalog: str
    schema: str
    watermark_table: str
    upload_audit_table: str
    upload_failure_table: str = "insurance_cosmos_upload_failures"
    sanitization_table: str = DEFAULT_SANITIZATION_TABLE
    # watermark_location: str
    # upload_audit_location: str

    @property
    def watermark_fqn(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.watermark_table}"

    @property
    def upload_audit_fqn(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.upload_audit_table}"

    @property
    def upload_failure_fqn(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.upload_failure_table}"

    @property
    def sanitization_fqn(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.sanitization_table}"


@dataclass(frozen=True)
class CosmosSettings:
    endpoint: str
    credential: str
    database: str
    container: str
    write_partitions: int = 3
    max_concurrency: int = 3
    operation_buffer: int = 12
    retry_total: int = 9


@dataclass(frozen=True)
class RuntimeSettings:
    pipeline_name: str
    source: SourceTables
    control: ControlTables
    cosmos: CosmosSettings

    @classmethod
    def from_mapping(
        cls,
        values: Mapping[str, str],
        *,
        cosmos_credential: str,
    ) -> RuntimeSettings:
        return cls(
            pipeline_name=_required(values, "pipeline_name"),
            source=SourceTables(
                catalog=_required(values, "source_catalog"),
                schema=_required(values, "source_schema"),
                combined_schema=_required(values, "combined_source_schema"),
                personal_vehicle=_required(values, "personal_vehicle_table"),
                fleet_vehicle=_required(values, "fleet_vehicle_table"),
                policy=_required(values, "policy_table"),
                clu_category=_required(values, "clu_category_table"),
                class_of_use=_required(values, "class_of_use_table"),
                policy_holder=_required(values, "policy_holder_table"),
                personal_named_driver=_required(values, "personal_named_driver_table"),
                fleet_named_driver=_required(values, "fleet_named_driver_table"),
                customer_organisation=_required(values, "customer_organisation_table"),
                customer_org_relation=_required(values, "customer_org_relation_table"),
                nav_insurer_family=_required(values, "nav_insurer_family_table"),
            ),
            control=ControlTables(
                catalog=_required(values, "control_catalog"),
                schema=_required(values, "control_schema"),
                watermark_table=_required(values, "watermark_table"),
                upload_audit_table=_required(values, "upload_audit_table"),
                upload_failure_table=_required(values, "upload_failure_table"),
                sanitization_table=(
                    values.get(
                        "sanitization_table",
                        DEFAULT_SANITIZATION_TABLE,
                    ).strip()
                    or DEFAULT_SANITIZATION_TABLE
                ),
                # watermark_location=_required(values, "watermark_table_location"),
                # upload_audit_location=_required(values, "upload_audit_table_location"),
            ),
            cosmos=CosmosSettings(
                endpoint=_required(values, "cosmos_endpoint"),
                credential=cosmos_credential,
                database=_required(values, "cosmos_database"),
                container=_required(values, "cosmos_container"),
                write_partitions=_positive_int(values, "cosmos_write_partitions", 3),
                max_concurrency=_positive_int(values, "cosmos_max_concurrency", 3),
                operation_buffer=_positive_int(values, "cosmos_operation_buffer", 12),
                retry_total=_positive_int(values, "cosmos_retry_total", 9),
            ),
        )
