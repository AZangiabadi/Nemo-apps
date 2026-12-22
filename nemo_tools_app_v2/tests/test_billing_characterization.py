from __future__ import annotations

import unittest

import pandas as pd

from nemo_app.billing.caps import apply_max_session_charge_caps, apply_project_charge_caps
from nemo_app.billing.prepare import (
    exclude_waived_charges,
    filter_invoice_quantity_rows,
    prepare_usage_dataframe,
)
from tests.fixtures import usage_frame


class BillingCharacterizationTests(unittest.TestCase):
    def test_bet_daily_cap_is_shared_across_projects_not_users(self) -> None:
        source = pd.concat([usage_frame().iloc[[0]]] * 3, ignore_index=True)
        source["Item"] = "Micrometrics ASAP 2020 HV BET analyzer"
        source["Quantity"] = 360.0
        source["Cost"] = 60.0
        source["End time"] = "04/10/2026 @ 03:00 PM"
        source.loc[0, ["Start time", "End time", "Project"]] = [
            "04/10/2026 @ 03:00 PM", "04/10/2026 @ 09:00 PM", "Other project"
        ]
        source["Username"] = None
        source.loc[2, "User"] = "Other user"
        for hourly in (True, False):
            result = prepare_usage_dataframe(source, apply_hourly_caps=hourly)
            self.assertEqual(result["Quantity"].tolist(), [180, 360, 360])
            self.assertEqual(result["Cost"].tolist(), [30, 60, 60])
            self.assertEqual(result.loc[0, "Original Cost"], 60)

    def test_bet_overnight_bills_up_to_nine_hours_each_day(self) -> None:
        source = usage_frame().iloc[[0]].copy()
        source["Item"] = "Renamed analyzer"
        source["Tool ID"] = 53
        source["Start time"] = "04/10/2026 @ 08:00 PM"
        source["End time"] = "04/11/2026 @ 12:00 PM"
        source["Quantity"] = 960.0
        source["Cost"] = 160.0
        for hourly in (True, False):
            result = prepare_usage_dataframe(source, apply_hourly_caps=hourly)
            self.assertEqual(result.loc[0, "Quantity"], 780)
            self.assertEqual(result.loc[0, "Cost"], 130)

    def test_live_tool_metadata_supplies_lab_and_id_cap_after_rename(self) -> None:
        source = usage_frame().iloc[:2].copy()
        source.loc[0, "Item"] = "Renamed PECVD"
        prepared = prepare_usage_dataframe(
            source,
            tools_by_id={26: "Renamed PECVD"},
            tool_labs={"Renamed PECVD": "Cleanroom"},
        )
        self.assertEqual(prepared.iloc[0]["Tool ID"], 26)
        self.assertEqual(prepared.iloc[0]["Quantity"], 240.0)
        self.assertEqual(prepared["Lab"].tolist(), ["Cleanroom", "Cleanroom"])

    def test_live_lab_by_id_takes_precedence_and_history_falls_back(self) -> None:
        source = usage_frame().iloc[[0]].copy()
        source["Tool ID"] = 26
        prepared = prepare_usage_dataframe(
            source,
            tools_by_id={26: "Renamed PECVD"},
            tool_labs={"Renamed PECVD": "SMCL"},
        )
        self.assertEqual(prepared.iloc[0]["Lab"], "SMCL")
        historical = prepare_usage_dataframe(source, tools_by_id={79: "FTIR"})
        self.assertEqual(historical.iloc[0]["Lab"], "Cleanroom")
        self.assertEqual(historical.iloc[0]["Quantity"], 240.0)

    def test_waived_tool_and_staff_charges_are_excluded(self) -> None:
        for column in ("Waived", "waived"):
            for value in (True, "true", " TRUE ", 1):
                with self.subTest(column=column, value=value):
                    source = usage_frame()
                    source[column] = [value, value, False, False, False]
                    prepared = prepare_usage_dataframe(source)
                    self.assertNotIn(
                        "Ada Lovelace", prepared.loc[~prepared["IsConsumable"], "User"].tolist()
                    )
                    self.assertNotIn("Original Quantity", prepared.columns)

    def test_waived_filter_keeps_false_and_missing_flags(self) -> None:
        source = usage_frame()
        source["Waived"] = [False, "false", None, 0, ""]
        pd.testing.assert_frame_equal(exclude_waived_charges(source), source)
        source["Waived"] = True
        self.assertTrue(exclude_waived_charges(source).empty)

    def test_cross_month_usage_is_billed_in_completion_month(self) -> None:
        source = usage_frame().iloc[[0]].copy()
        source.loc[source.index[0], "Start time"] = "04/30/2026 @ 11:00 PM"
        source.loc[source.index[0], "End time"] = "05/01/2026 @ 01:00 AM"

        prepared = prepare_usage_dataframe(source, apply_caps=False)

        self.assertEqual(prepared.iloc[0]["Period"], "2026-05")

    def test_missing_or_invalid_end_time_falls_back_to_start_month(self) -> None:
        source = pd.concat([usage_frame().iloc[[0]]] * 2, ignore_index=True)
        source.loc[0, "End time"] = ""
        source.loc[1, "End time"] = "03/31/2026 @ 11:00 PM"

        prepared = prepare_usage_dataframe(source, apply_caps=False)

        self.assertEqual(prepared["Period"].tolist(), ["2026-04", "2026-04"])

    def test_hourly_cap_preserves_original_values(self) -> None:
        prepared = prepare_usage_dataframe(usage_frame(), apply_caps=False)
        capped = apply_max_session_charge_caps(prepared)
        pecvd = capped.loc[capped["Item_norm"].eq("Oxford PECVD")].iloc[0]
        self.assertEqual(pecvd["Original Quantity"], 600.0)
        self.assertEqual(pecvd["Quantity"], 240.0)
        self.assertEqual(pecvd["Original Cost"], 100.0)
        self.assertEqual(pecvd["Cost"], 40.0)

    def test_project_cap_allocates_exact_cents(self) -> None:
        frame = pd.DataFrame(
            [
                {
                    "Period": "2026-04",
                    "Billable User Key": "al1",
                    "Project": "P1",
                    "Application identifier": "Local",
                    "IsToolUsageCharge": True,
                    "IsStaffCharge": False,
                    "Cost": 1000.0,
                },
                {
                    "Period": "2026-04",
                    "Billable User Key": "al1",
                    "Project": "P1",
                    "Application identifier": "Local",
                    "IsToolUsageCharge": True,
                    "IsStaffCharge": False,
                    "Cost": 1000.0,
                },
            ]
        )
        capped = apply_project_charge_caps(frame)
        self.assertEqual(capped["Cost"].tolist(), [750.0, 750.0])
        self.assertAlmostEqual(capped["Project Cap Reduction"].sum(), 500.0)

    def test_staff_time_inherits_matching_tool_lab(self) -> None:
        prepared = prepare_usage_dataframe(usage_frame(), apply_caps=False)
        staff = prepared.loc[prepared["IsStaffCharge"]].iloc[0]
        self.assertEqual(staff["Lab"], "Cleanroom")

    def test_invoice_filter_removes_missed_and_one_minute_usage(self) -> None:
        prepared = prepare_usage_dataframe(usage_frame(), apply_caps=False)
        filtered = filter_invoice_quantity_rows(
            prepared.loc[~prepared["IsMissedReservation"]].copy()
        )
        self.assertEqual(len(filtered), 3)
        self.assertFalse(filtered["IsMissedReservation"].any())
        self.assertFalse(((filtered["Type"] == "tool_usage") & (filtered["Quantity"] <= 1)).any())


if __name__ == "__main__":
    unittest.main()
