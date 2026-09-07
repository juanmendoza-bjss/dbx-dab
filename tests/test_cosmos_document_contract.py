import json

from insurance_etl.mapping.cosmos_document import build_cosmos_documents

def sample_row(**overrides):
    row = {
        "type": "P",
        "vrm": "IVTT006",
        "policy_nbr": "GTG52856TES010",
        "ppcc": "1",
        "insurer_name": "AVIVA INS LTD TEST - 678128716140928872631531278",
        "cou_code": "014",
        "cou_description": "S,D&P EXCLUDING COMMUTING",
        "eff_date": "2025-12-30",
        "exp_date": "2026-12-30",
        "nav_org_id": "N1933",
        "nav_da_id": None,
        "insurer_id": "218",
        "vehicle_instep_cd": "41564801",
        "usage_taxi_phv": "N",
        "usage_goods": "N",
        "usage_commercial": "N",
        "auto_renewal": "N",
        "cancel_lapse_ind": "N",
        "orig_eff_date": "2026-08-26",
        "ph_name": "Mr Scott Graham",
        "ph_dob": "19630328",
        "ph_postcode": "SW3 2DB",
        "nm_dr_1_name": None,
        "nm_dr_1_excluded": "-",
        "nm_dr_1_dob": None,
        "nm_dr_2_name": None,
        "nm_dr_2_excluded": "-",
        "nm_dr_2_dob": None,
        "nm_dr_3_name": None,
        "nm_dr_3_excluded": "-",
        "nm_dr_3_dob": None,
        "nm_dr_4_name": None,
        "nm_dr_4_excluded": "-",
        "nm_dr_4_dob": None,
        "nm_dr_5_name": None,
        "nm_dr_5_excluded": "-",
        "nm_dr_5_dob": None,
        "nm_dr_6_name": None,
        "nm_dr_6_excluded": "-",
        "nm_dr_6_dob": None,
        "created_on": "2026-08-26T09:54:28.446+00:00",
        "updated_on": "2026-08-26T09:54:33.228+00:00",
    }
    row.update(overrides)
    return row


def mapped_documents(spark_session, dataset_version, *rows):
    candidates = spark_session.createDataFrame(list(rows))
    candidates = candidates.withColumn(
        "created_on", candidates.created_on.cast("timestamp")
    ).withColumn(
        "updated_on", candidates.updated_on.cast("timestamp")
    )
    result = build_cosmos_documents(
        candidates,
        dataset_version=dataset_version,
    ).collect()
    return [json.loads(row["document_json"]) for row in result], result


def test_sample_row_maps_to_cosmos_contract(spark_session, dataset_version):
    documents, output_rows = mapped_documents(spark_session, dataset_version, sample_row())
    document = documents[0]
    payload = document["payload"]

    assert document["id"] == "IVTT006"
    assert document["vrm"] == "IVTT006"
    assert document["datasetVersion"] == "2026-09-04T10:20:30.123456+00:00"
    assert payload["policy_nbr"] == "GTG52856TES010"
    assert payload["insurer"] == "AVIVA INS LTD TEST - 678128716140928872631531278"
    assert payload["eff_date"] == "2025-12-30"
    assert payload["exp_date"] == "2026-12-30"
    assert payload["orig_eff_date"] == "2026-08-26"
    assert payload["policyholder"] == {
        "name": "Mr Scott Graham",
        "dob": "1963-03-28",
        "postcode": "SW3 2DB",
    }
    assert output_rows[0]["source_watermark"].isoformat().startswith("2026-08-26T09:54:33.228")


def test_named_drivers_are_mapped_and_nulls_are_retained(spark_session, dataset_version):
    documents, _ = mapped_documents(
        spark_session,
        dataset_version,
        sample_row(
            nm_dr_1_name="Jamie Graham",
            nm_dr_1_excluded="N",
            nm_dr_1_dob="20000615",
            nm_dr_2_name="Taylor Graham",
            nm_dr_2_excluded="Y",
            nm_dr_2_dob="19991201",
        ),
    )
    drivers = documents[0]["payload"]["named_drivers"]

    assert drivers["named_driver_1"] == {
        "name": "Jamie Graham", "dob": "2000-06-15", "excluded": "N",
    }
    assert drivers["named_driver_2"] == {
        "name": "Taylor Graham", "dob": "1999-12-01", "excluded": "Y",
    }
    assert drivers["named_driver_3"] == {"name": None, "dob": None, "excluded": "-"}


def test_updated_on_is_used_as_source_watermark(spark_session, dataset_version):
    documents, output_rows = mapped_documents(
        spark_session,
        dataset_version,
        sample_row(
            created_on="2026-08-26T09:54:33.228+00:00",
            updated_on="2026-08-27T09:00:00.000+00:00",
        ),
    )

    assert documents[0]["id"] == "IVTT006"
    assert output_rows[0]["source_watermark"].isoformat().startswith("2026-08-27T09:00:00")


def test_null_updated_on_falls_back_to_created_on(spark_session, dataset_version):
    _, output_rows = mapped_documents(
        spark_session,
        dataset_version,
        sample_row(updated_on=None),
    )

    assert output_rows[0]["source_watermark"].isoformat().startswith("2026-08-26T09:54:28.446")


def test_multiple_source_rows_produce_multiple_documents(spark_session, dataset_version):
    documents, _ = mapped_documents(
        spark_session,
        dataset_version,
        sample_row(vrm="IVTT006"),
        sample_row(vrm="IVTT007", policy_nbr="POLICY-2"),
    )

    assert [document["id"] for document in documents] == ["IVTT006", "IVTT007"]
