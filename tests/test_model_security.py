import pathlib
import sys
import types
import unittest
from unittest.mock import MagicMock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))


def _install_google_stubs():
    google_mod = types.ModuleType("google")
    cloud_mod = types.ModuleType("google.cloud")
    bq_mod = types.ModuleType("google.cloud.bigquery")
    storage_mod = types.ModuleType("google.cloud.storage")
    functions_mod = types.ModuleType("google.cloud.functions")
    exc_mod = types.ModuleType("google.cloud.exceptions")

    class ScalarQueryParameter:
        def __init__(self, name, type_, value):
            self.name = name
            self.type_ = type_
            self.value = value

    class QueryJobConfig:
        def __init__(self, query_parameters=None):
            self.query_parameters = query_parameters or []

    class NotFound(Exception):
        pass

    bq_mod.Client = MagicMock
    bq_mod.ScalarQueryParameter = ScalarQueryParameter
    bq_mod.QueryJobConfig = QueryJobConfig
    storage_mod.Client = MagicMock
    functions_mod.CloudFunctionsServiceClient = MagicMock
    exc_mod.NotFound = NotFound

    cloud_mod.bigquery = bq_mod
    cloud_mod.storage = storage_mod
    cloud_mod.functions = functions_mod
    cloud_mod.exceptions = exc_mod
    google_mod.cloud = cloud_mod

    sys.modules["google"] = google_mod
    sys.modules["google.cloud"] = cloud_mod
    sys.modules["google.cloud.bigquery"] = bq_mod
    sys.modules["google.cloud.storage"] = storage_mod
    sys.modules["google.cloud.functions"] = functions_mod
    sys.modules["google.cloud.exceptions"] = exc_mod


_install_google_stubs()
from Model_automation import model  # noqa: E402


class _FakeRequest:
    def __init__(self, payload):
        self._payload = payload

    def get_json(self, silent=True):
        return self._payload


class TestModelSecurity(unittest.TestCase):
    def test_new_count_uses_parameterized_query(self):
        client = MagicMock()
        table = MagicMock()
        table.num_rows = 120
        client.get_table.return_value = table
        row = MagicMock()
        row.row_count = 100
        job = MagicMock()
        job.result.return_value = [row]
        client.query.return_value = job

        pct = model.new_count(
            "retail-pipeline-beamlytics.Retail_Store.clean_clickstream_data",
            "retail-pipeline-beamlytics.Retail_Store.row_count",
            "clean_clickstream_data' OR '1'='1",
            client=client,
        )
        self.assertAlmostEqual(pct, 20.0)
        args, kwargs = client.query.call_args
        self.assertIn("WHERE table_name = @stream_data", args[0])
        self.assertNotIn("OR '1'='1", args[0])
        params = kwargs["job_config"].query_parameters
        self.assertEqual(len(params), 1)
        self.assertEqual(params[0].name, "stream_data")
        self.assertEqual(params[0].value, "clean_clickstream_data' OR '1'='1")

    def test_rejects_sql_injection_in_identifiers(self):
        with self.assertRaises(ValueError):
            model.new_count(
                "retail-pipeline-beamlytics.Retail_Store.t; DROP TABLE x--",
                "retail-pipeline-beamlytics.Retail_Store.row_count",
                "tbl",
                client=MagicMock(),
            )
        with self.assertRaises(ValueError):
            model.export_model_to_gcs(
                MagicMock(),
                "retail-pipeline-beamlytics1",
                "Retail_Store1",
                "bad`model",
                "automation_bucket4",
            )
        with self.assertRaises(ValueError):
            model.export_model_to_gcs(
                MagicMock(),
                "retail-pipeline-beamlytics1",
                "Retail_Store1",
                "customer_churn_model",
                "bucket'; DROP TABLE x--",
            )

    def test_endpoints_return_400_on_malicious_payloads(self):
        body, status = model.automate_model_training(
            _FakeRequest({"project_id": "bad`project; --"})
        )
        self.assertEqual(status, 400)
        self.assertIn("error", body)

        body, status = model.predict(
            _FakeRequest({"model_id": "m`; SELECT 1 --"})
        )
        self.assertEqual(status, 400)
        self.assertIn("error", body)


if __name__ == "__main__":
    unittest.main()
