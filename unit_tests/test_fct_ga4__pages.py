import pytest
from dbt.tests.util import check_relations_equal, read_file, run_dbt
from definitions import get_test_configs

TEST_CONFIGS = get_test_configs(__file__)

# /a on 2022-01-01:
#   - client A views the page twice in its first session and once in its second session
#   - client B views the page once in its third session
#   - one page view has no client_key or session_key because consent was denied
# => 5 page views, 2 distinct clients, 1 new client
mock_stg_ga4__event_page_view_csv = """event_date_dt,stream_id,page_location,page_key,page_engagement_key,event_name,client_key,session_number,entrances
2022-01-01,1,/a,2022-01-01/a,A1a,page_view,A,1,1
2022-01-01,1,/a,2022-01-01/a,A1a,page_view,A,1,0
2022-01-01,1,/a,2022-01-01/a,A2a,page_view,A,2,1
2022-01-01,1,/a,2022-01-01/a,B3a,page_view,B,3,1
2022-01-01,1,/a,2022-01-01/a,,page_view,,1,0
2022-01-01,1,/b,2022-01-01/b,A1b,page_view,A,1,0
2022-01-02,1,/a,2022-01-02/a,A3a,page_view,A,3,1
""".lstrip()

mock_stg_ga4__page_engaged_time_csv = """page_engagement_key,page_engagement_time_msec,page_engagement_denominator
A1a,1000,2
A2a,3000,1
B3a,5000,1
A1b,,
A3a,2000,1
""".lstrip()

mock_stg_ga4__event_scroll_csv = """event_date_dt,page_location,event_name
2022-01-01,/a,scroll
2022-01-01,/a,scroll
""".lstrip()

expected_csv = """event_date_dt,stream_id,page_location,page_views,distinct_client_keys,new_client_keys,entrances,total_engagement_time_msec,avg_engagement_time_denominator,scroll_events
2022-01-01,1,/a,5,2,1,3,9000,4,2
2022-01-01,1,/b,1,1,1,0,,,0
2022-01-02,1,/a,1,1,0,1,2000,1,0
""".lstrip()

actual = read_file(TEST_CONFIGS.get("actual"))


class TestFctGa4Pages:
    # everything that goes in the "seeds" directory (= CSV format)
    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "stg_ga4__event_page_view.csv": mock_stg_ga4__event_page_view_csv,
            "stg_ga4__page_engaged_time.csv": mock_stg_ga4__page_engaged_time_csv,
            "stg_ga4__event_scroll.csv": mock_stg_ga4__event_scroll_csv,
            "expected.csv": expected_csv,
        }

    # everything that goes in the "models" directory (= SQL)
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "actual.sql": actual,
        }

    def test_mock_run_and_check(self, project):
        run_dbt(["build"])
        check_relations_equal(project.adapter, ["actual", "expected"])
