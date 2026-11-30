import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import os
import pandas as pd
from helper_functions import get_monday_str, weekly_data_path

# TODO: Refactor using polars

def main():
    monday_str = get_monday_str()
    data_path = PROJECT_ROOT / f"weekly_data/{monday_str}"

    for path in os.listdir(data_path):
        if path.startswith("full_data"):
            weekly_data = pd.read_excel(f"{data_path}/{path}", sheet_name="Sheet1")
            weekly_data = weekly_data.drop(columns=["post_text_embedding"], errors="ignore")
            cols = list(weekly_data.columns)
            cols[35] = "id-2"   # column AJ
            cols[55] = "id-3"   # column BD
            weekly_data.columns = cols

    # Set author_name = "author {mention_id}" for anonymous users
    anonymous_mask = (
        weekly_data["author_name"].fillna("")
        .str.strip().str.lower().str.startswith("anonymous")
    )

    weekly_data.loc[anonymous_mask, "author_name"] = (
        "author " + weekly_data.loc[anonymous_mask, "id"].astype(str)
    )

    # Correct subcategory tags
    tagging_corrections = {
        "Overall Satisfaction With the Car": "Overall Satisfaction with the Vehicle",
        "Overall Satisfaction with the Car": "Overall Satisfaction with the Vehicle",
        "Range": "Range/Consumption",
        "Switching to Another Brand": "Switching to Another Vehicle",
        "Overall Disappointment With the Brand": "Overall Satisfaction with the Brand",
        "Communication From Brand": "Communication from Brand",
        "Aftersales (OEM App Support)": "OEM App Support Team",
        "Owners Manual": "Owner's Manual",
        "Communication With Dealer": "Communication with Dealer",
        "Consumption/Range": "Range/Consumption",
        "Infotainment": "Infotainment/Centerstack",
    }
    weekly_data["feedback_subcategory"] = weekly_data["feedback_subcategory"].replace(tagging_corrections)

    # Adding 'Validation' column next to translated text
    weekly_data.insert(11, "Validation", "")

    # When ownership_status is blank, fill from ownership_second
    weekly_data["ownership_status"] = weekly_data["ownership_status"].astype(object)
    weekly_data.loc[weekly_data["ownership_status"].isna(), "ownership_status"] = weekly_data.loc[
        weekly_data["ownership_status"].isna(), "ownership_second"
    ]
    # Real booleans, blanks as False. Parquet needs one type per column, so no "False" strings
    # (the old xlsx round trip turned those into booleans anyway)
    bool_values = {True: True, False: False, "True": True, "False": False, "TRUE": True, "FALSE": False}
    for col in ["model_comparison", "is_malfunction"]:
        weekly_data[col] = weekly_data[col].map(bool_values).fillna(False).astype(bool)

    weekly_data.to_parquet(weekly_data_path(monday_str, PROJECT_ROOT), index=False)


if __name__ == "__main__":
    main()
