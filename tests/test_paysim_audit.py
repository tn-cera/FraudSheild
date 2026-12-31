import json
import tempfile
import unittest
from pathlib import Path

from scripts.audit_paysim import audit


HEADER = "step,type,amount,nameOrig,nameDest,isFraud,isFlaggedFraud\n"


class PaySimAuditTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "paysim.csv"

    def scan(self, data, limit=10_000, header=HEADER):
        self.path.write_text(header + data, encoding="utf-8-sig")
        return audit(self.path, limit)

    def test_limit_counts_eligible_rows_in_file_order_and_scan_continues(self):
        result = self.scan(
            "1,PAYMENT,15,payer1,B,0,1\n"
            "2,CASH_OUT,0,payer2,B,1,0\n"
            "8,TRANSFER,40,payer3,B,1,0\n"
            "8,CASH_OUT,20,payer4,B,0,0\n"
            "3,TRANSFER,50,payer5,B,0,0\n",
            limit=2,
        )
        self.assertEqual(result["raw"]["rows"], 5)
        self.assertEqual(result["by_type"]["PAYMENT"]["fraud"], 0)
        self.assertEqual(result["excluded_amount_after_type_filter"]["fraud"], 1)
        self.assertEqual(result["eligible"]["fraud_pct"], 33.333333)
        self.assertEqual(result["eligible"]["distinct_steps"], 2)
        self.assertEqual(result["first_eligible_rows"], {
            "rows": 2, "fraud": 1, "fraud_pct": 50.0,
            "distinct_steps": 1, "min_step": 8, "max_step": 8,
        })
        self.assertNotIn("payer", json.dumps(result, allow_nan=False))

    def test_nonpositive_and_nonfinite_amounts_leave_empty_sample(self):
        result = self.scan("".join(f"2,TRANSFER,{x},X,Y,1,0\n" for x in ("-1", "0", "nan", "inf")))
        self.assertEqual(result["excluded_amount_after_type_filter"]["rows"], 4)
        self.assertIsNone(result["eligible"]["fraud_pct"])
        self.assertIsNone(result["first_eligible_rows"]["min_step"])
        self.assertEqual(result["first_eligible_rows"]["distinct_steps"], 0)

    def test_reordered_minimal_columns_and_limit_larger_than_file(self):
        result = self.scan("0,B,A,1,CASH_OUT,4\n", header="isFraud,nameDest,nameOrig,step,type,amount\n")
        self.assertEqual(result["eligible"], result["first_eligible_rows"])
        self.assertEqual(result["eligible"]["fraud_pct"], 0.0)

    def test_rejects_bad_headers_empty_input_and_invalid_limit(self):
        with self.assertRaisesRegex(ValueError, "isFraud"):
            self.scan("", header="step,type,amount,nameOrig,nameDest\n")
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.scan("", header=HEADER.strip() + ",step\n")
        with self.assertRaisesRegex(ValueError, "no data"):
            self.scan("")
        with self.assertRaisesRegex(ValueError, "positive"):
            self.scan("", limit=0)

    def test_malformed_data_is_reported_even_after_limit(self):
        for row in ("0,TRANSFER,1,A,B,0,0", "1,TRANSFER,1,A,B,2,0",
                    "1,CASH_OUT,bad,A,B,0,0", "1,TRANSFER"):
            with self.subTest(row=row), self.assertRaisesRegex(ValueError, "line 3"):
                self.scan("1,TRANSFER,1,A,B,0,0\n" + row, limit=1)
