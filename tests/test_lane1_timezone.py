# from inspect import getsource

# from insurance_etl.mapping.cosmos_document import COSMOS_TIMEZONE
# from insurance_etl.orchestration.lane1 import run_lane1


# def test_lane1_sets_spark_session_to_utc() -> None:
#     source = getsource(run_lane1)

#     assert 'spark.conf.set("spark.sql.session.timeZone", COSMOS_TIMEZONE)' in source
#     assert COSMOS_TIMEZONE == "UTC"
