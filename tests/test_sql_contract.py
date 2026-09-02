from importlib.resources import files


def test_lane1_sql_uses_native_parameter_markers() -> None:
    sql = files("insurance_etl.sql").joinpath("lane1_extract.sql").read_text("utf-8")

    assert ":watermark_value" in sql
    assert "IDENTIFIER(:source_catalog" in sql
    assert "{{" not in sql
    assert "created_on > CAST(:watermark_value AS TIMESTAMP)" in sql


def test_new_lane1_sql_has_no_environment_specific_table_names() -> None:
    sql = files("insurance_etl.sql").joinpath("lane1_extract_big_query.sql").read_text("utf-8")

    assert "dev_bronze" not in sql.lower()
    assert "IDENTIFIER(:source_catalog" in sql
    assert ":combined_source_schema" in sql
    assert ":customer_organisation_table" in sql
    assert ":customer_org_relation_table" in sql
    assert ":nav_insurer_family_table" in sql


def test_new_lane1_sql_uses_native_watermark_parameter() -> None:
    sql = files("insurance_etl.sql").joinpath("lane1_extract_big_query.sql").read_text("utf-8")

    assert "CAST(:watermark_value AS TIMESTAMP) IS NULL" in sql
    assert "v_created_on > CAST(:watermark_value AS TIMESTAMP)" in sql
    assert "v_updated_on > CAST(:watermark_value AS TIMESTAMP)" in sql
    assert "2026-08-21 00:00:00" not in sql
