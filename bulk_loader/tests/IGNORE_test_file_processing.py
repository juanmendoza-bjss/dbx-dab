import csv
import io
import os
import sys
import unittest
from unittest.mock import Mock, patch

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from shared.api_client import CriticalApiFailure, call_insurance_api, flatten_payload
from shared.csv_validation import extract_validated_vrms, validate_input_csv
from bulk_loader.shared.output_csv import build_output_csv


class FileProcessingRegressionTests(unittest.TestCase):
    def test_valid_input_with_additional_columns(self):
        raw = b"vrm,reference,case_id\nAB12CDE,123,A1\ncount=1\n"
        self.assertIsNone(validate_input_csv(raw, "client1.csv"))
        self.assertEqual(extract_validated_vrms(raw), ["AB12CDE"])

    def test_single_column_input_without_delimiter_is_valid(self):
        self.assertIsNone(validate_input_csv(b"vrm\nAB12CDE\ncount=1\n", "client1.csv"))

    def test_non_comma_delimiter_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Invalid delimiter"):
            validate_input_csv(b"vrm;reference\nAB12CDE;123\ncount=1\n", "client1.csv")

    def test_empty_vrm_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "VRM values must not be empty"):
            validate_input_csv(b"vrm,reference\n,123\ncount=1\n", "client1.csv")

    def test_count_mismatch_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Footer count mismatch"):
            validate_input_csv(b"vrm\nAB12CDE\ncount=2\n", "client1.csv")

    def test_non_csv_filename_is_rejected(self):
        with self.assertRaisesRegex(ValueError, r"\.csv"):
            validate_input_csv(b"vrm\nAB12CDE\ncount=1\n", "client1.txt")

    def test_payload_flattening_omits_named_drivers_group(self):
        flattened = flatten_payload({
            "policyholder": {"name": "Jane Doe", "age": "63"},
            "named_drivers": {"named_driver_1": {"name": "John Doe"}},
        })
        self.assertEqual(flattened["policyholder_name"], "Jane Doe")
        self.assertEqual(flattened["named_driver_1_name"], "John Doe")
        self.assertNotIn("named_drivers_named_driver_1_name", flattened)

    @patch("shared.api_client.requests.post")
    def test_api_200_returns_payload_fields(self, post):
        response = Mock(status_code=200)
        response.json.return_value = {"payload": [{"policy_nbr": "POL123"}]}
        post.return_value = response
        with patch("shared.api_client.INSURANCE_API_URL", "https://api.example"):
            row = call_insurance_api("AB12CDE")
        self.assertEqual(row["api_status_code"], "200")
        self.assertEqual(row["policy_nbr"], "POL123")

    @patch("shared.api_client.requests.post")
    def test_api_4xx_returns_detail(self, post):
        response = Mock(status_code=404, text='{"detail":"No insurance record found"}')
        response.json.return_value = {"detail": "No insurance record found"}
        post.return_value = response
        with patch("shared.api_client.INSURANCE_API_URL", "https://api.example"):
            row = call_insurance_api("CK68ZDD")
        self.assertEqual(row["api_status_message"], "No insurance record found")
        self.assertNotIn("policy_nbr", row)

    @patch("shared.api_client.requests.post")
    def test_api_5xx_is_critical(self, post):
        post.return_value = Mock(status_code=503, text="Service unavailable")
        with patch("shared.api_client.INSURANCE_API_URL", "https://api.example"):
            with self.assertRaises(CriticalApiFailure):
                call_insurance_api("AB12CDE")

    def test_output_has_payload_columns_and_blanks_for_4xx_rows(self):
        rows = [
            {"vrm": "AB12CDE", "api_status_code": "200", "api_status_message": "OK", "policy_nbr": "POL123"},
            {"vrm": "CK68ZDD", "api_status_code": "404", "api_status_message": "No insurance record found"},
        ]
        parsed = list(csv.DictReader(io.StringIO(build_output_csv(rows).decode("utf-8"))))
        self.assertEqual(parsed[0]["policy_nbr"], "POL123")
        self.assertEqual(parsed[1]["policy_nbr"], "")


if __name__ == "__main__":
    unittest.main()
