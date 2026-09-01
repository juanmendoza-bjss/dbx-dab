from importlib.resources import files


def test_lane1_sql_uses_native_parameter_markers() -> None:
    sql = files("insurance_etl.sql").joinpath("lane1_extract.sql").read_text("utf-8")

    assert ":watermark_value" in sql
    assert "IDENTIFIER(:source_catalog" in sql
    assert "{{" not in sql
    assert "created_on > CAST(:watermark_value AS TIMESTAMP)" in sql
    assert sql.count("veh.created_on,\n        veh.updated_on") == 3
