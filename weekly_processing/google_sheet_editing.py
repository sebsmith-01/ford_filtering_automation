import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from helper_functions import get_monday_str, google_sheet_to_dataframe, get_cell_list, get_spreadsheet_url, save_spreadsheet_url, timed, format_seconds, read_weekly_data
from google_sheet_processor import GoogleSheetProcessor, _a1_col_to_index, _col_index_to_a1, extract_file_id
from auth import get_creds, get_service_account_email
from ad_hoc.collect_report_sheets import add_new_sheet as add_to_report_folder
import pandas as pd
import numpy as np


EU5 = ["DE", "FR", "ES", "IT", "UK"]
EU7 = ["DE", "FR", "ES", "IT", "UK", "NL", "NO"]

TEMPLATE_URL = "https://docs.google.com/spreadsheets/d/1WridMYMZ4uuJWrNLmkG6JSTjLk7oEUi_ZSaDKvA2AfQ/edit#gid=0"
VISIBLE_COLS = ["A", "D", "F", "K", "L", "O", "Z", "AE", "AI", "AJ", "AY", "BC", "BD", "BH", "BN", "BO", "BP"]
STATUS_ORDER = {"Owner": 3, "Pre-Ownership": 2, "Showing Interest": 1}

# Tabs that are manually curated week-over-week (not regenerated from scraped data).
# The template's copy of these is a stale snapshot, so each week's accumulated edits
# must be carried forward from last week's spreadsheet instead of taken from the template.
OWNER_TABS = ["Kuga Owners", "Puma Owners"]


def apply_validation_dropdown(sheet: GoogleSheetProcessor, tab_name: str, df: pd.DataFrame) -> None:
    """Copy the 'Validation Checklist'!A1 dropdown onto a tab's Validation column, if present."""
    if df.empty or "Validation" not in df.columns:
        return
    col_letter = _col_index_to_a1(df.columns.get_loc("Validation"))
    sheet.copy_data_validation("Validation Checklist", "A1", tab_name, col_letter)


def carry_forward_owner_tabs(sheet: GoogleSheetProcessor, prev_url: str | None, creds) -> None:
    """Copy manually-curated owner-tracking tabs from last week's spreadsheet into the new one."""
    if not prev_url:
        print("  no previous spreadsheet link found, skipping owner tab carry-forward")
        return

    prev_sheet = GoogleSheetProcessor(extract_file_id(prev_url), creds)
    for tab_name in OWNER_TABS:
        if tab_name not in prev_sheet.tab_ids or tab_name not in sheet.tab_ids:
            print(f"  skipping '{tab_name}' (tab not found in previous or new sheet)")
            continue
        df = prev_sheet.read_tab(tab_name)
        if df.empty:
            continue
        sheet.overwrite_tab(tab_name, df)
        apply_validation_dropdown(sheet, tab_name, df)
        print(f"  carried forward '{tab_name}' from last week's sheet")


def main(test: bool = False) -> str:
    """Run google sheet editing pipeline. Returns the new spreadsheet ID.

    test=True builds a throwaway copy for timing/debugging: it gets a TEST name, isn't
    added to the 'For report' folder and isn't recorded in spreadsheet_links.csv, so
    autovalidation and tagging_accuracy keep using the real sheet."""
    creds = get_creds()
    monday_str = get_monday_str()
    # Most recent sheet on record — if this week's sheet is being recreated, that's this week's
    # existing sheet, so owner-tab edits made in it since Monday are carried over too
    prev_url = get_spreadsheet_url()

    with timed("read filtering instructions"):
        filtering_instructions = google_sheet_to_dataframe("ford_filtering_steps", "17kK-tOIpwBsYT_I98Me8SwGqq-5MBJZAXWxB7AlVsvQ")
        filtering_instructions.set_index("vehicle_model", inplace=True)

    # For each vehicle id in current ownership database, add posts from vehicle's owners into corresponding tab
    with timed("read weekly data + ownership database"):
        weekly_data = read_weekly_data(monday_str)
        ownership_database = pd.read_csv(PROJECT_ROOT / f"ownership_databases/ownership_database_{monday_str}.csv")

    ownership_counts = (
        ownership_database
        .loc[ownership_database["ownership_status"] == "Owner", ["author_name", "desired_vehicle_id"]]
        .groupby("author_name")["desired_vehicle_id"]
        .nunique()
        .astype(int)
    )

    with timed("copy template, share, add to folder"):
        # Test sheets mustn't start with "For report", or collect_report_sheets.py would pick them up
        sheet_name = f"TEST pipeline_{monday_str}" if test else f"For report_{monday_str}_2"
        sheet = GoogleSheetProcessor.from_template(TEMPLATE_URL, sheet_name, creds)

        # Copies don't keep the template's sharing; tagging_accuracy.py reads the sheet as the service account
        sheet.share_with(get_service_account_email())

        if not test:
            print("Adding new sheet to the 'For report' Drive folder...")
            add_to_report_folder(sheet.spreadsheet_id, creds)

    print("Carrying forward owner-tracking tabs from last week's sheet...")
    with timed("carry forward owner tabs"):
        carry_forward_owner_tabs(sheet, prev_url, creds)

    tab_timings: dict[str, float] = {}

    grouped = ownership_database.groupby(["desired_vehicle_id", "vehicle_name"], dropna=False)

    # Iterating through ownership database and adding all posts from vehicle owners to corresponding vehicle tab
    # Note that for this code to work, the vehicle name in ownership table must be the same as the tab name
    for (_, vehicle_name), grp in grouped:
        if pd.isna(vehicle_name) or str(vehicle_name).strip() == "":
            print(f"skipping {vehicle_name}")
            continue  # skip rows without a usable tab name

        # Resolve each author's *best* status by precedence
        grp = grp.copy()
        grp["__rank"] = grp["ownership_status"].map(STATUS_ORDER).fillna(0)
        best = (
            grp.sort_values("__rank", ascending=False)
               .drop_duplicates(subset=["author_name"], keep="first")
        )
        author_to_status = dict(zip(best["author_name"], best["ownership_status"]))
        authors = set(author_to_status.keys())

        brands = get_cell_list(filtering_instructions, vehicle_name, "brand")
        model_searches = get_cell_list(filtering_instructions, vehicle_name, "model_searches")
        location_domains = get_cell_list(filtering_instructions, vehicle_name, "location_domain_posts")
        all_domains = get_cell_list(filtering_instructions, vehicle_name, "all_domain_posts")
        thread_searches = get_cell_list(filtering_instructions, vehicle_name, "thread_title")
        is_eu7 = filtering_instructions.loc[vehicle_name]["is_EU7"]
        exclude_fb_comments = filtering_instructions.loc[vehicle_name]["exclude_fb_comments"]
        country_codes = EU7 if is_eu7 else EU5

        # Build filtering masks
        m_authors = weekly_data["author_name"].isin(authors)
        m_models = (
            weekly_data["brand"].isin(brands) &
            weekly_data["model"].isin(model_searches) &
            weekly_data["country_code"].isin(country_codes)
        ) if brands and model_searches else False

        m_all_domains = weekly_data["domain"].isin(all_domains)
        m_loc_domains = (
            weekly_data["domain"].isin(location_domains) &
            weekly_data["country_code"].isin(country_codes)
        ) if location_domains else False
        m_threads = weekly_data["thread_title"].isin(thread_searches)

        include_mask = m_authors | m_models | m_all_domains | m_loc_domains | m_threads
        # Exclusion overrides every include mask, owner posts included
        if exclude_fb_comments:
            m_fb_comments = (
                (weekly_data["data_source"] == "Facebook Groups") &
                (weekly_data["mention_type"] == "Comment")
            )
            include_mask = include_mask & ~m_fb_comments
        data_to_add = weekly_data.loc[include_mask].copy()

        data_to_add["vehicle_ownership_status"] = np.where(
            data_to_add["author_name"].isin(authors),
            data_to_add["author_name"].map(author_to_status),
            ""
        )

        data_to_add["ownership_count"] = data_to_add["author_name"].map(ownership_counts).fillna(0).astype(int)

        data_to_add = (
            data_to_add
            .assign(__rank=data_to_add["vehicle_ownership_status"].map(STATUS_ORDER).fillna(0))
            .sort_values("__rank", ascending=False)
            .drop_duplicates(subset=["post_text", "feedback_subcategory"], keep="first")
            .drop(columns="__rank")
        )

        keep_idx = [_a1_col_to_index(c) for c in VISIBLE_COLS]
        max_cols = max(len(data_to_add.columns), max(keep_idx) + 1)
        with timed(f"{vehicle_name} write ({len(data_to_add):,} rows)", tab_timings):
            sheet.overwrite_tab(vehicle_name, data_to_add)
            apply_validation_dropdown(sheet, vehicle_name, data_to_add)
            sheet.hide_columns_except(vehicle_name, VISIBLE_COLS, max_cols)
            sheet.reset_row_heights(vehicle_name)

        print(f"Pasted all posts into {vehicle_name} tab written by its verified owners!")

    print(f"  ⏱ tab writes total: {format_seconds(sum(tab_timings.values()))}")

    print(f"Populated: {sheet.url}")
    if not test:
        save_spreadsheet_url(monday_str, sheet.url)

    return sheet.spreadsheet_id


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--test", action="store_true",
                        help="build a TEST sheet that isn't filed in the report folder or spreadsheet_links.csv")
    main(test=parser.parse_args().test)
