import datetime
import time
from contextlib import contextmanager
from pathlib import Path
import pandas as pd
from urllib.parse import quote

PROJECT_ROOT = Path(__file__).resolve().parent

# One row per week of data: the Monday it belongs to and the URL of that week's Google Sheet
SPREADSHEET_LINKS_PATH = PROJECT_ROOT / "spreadsheet_links.csv"

def weekly_data_path(monday_str: str, root: Path = PROJECT_ROOT) -> Path:
    """The cleaned weekly dataset add_facebook_names.py writes (parquet; xlsx before w/c 2026-10-26)."""
    return root / f"weekly_data/{monday_str}/added_facebook_names_{monday_str}.parquet"

def read_weekly_data(monday_str: str, columns: list[str] | None = None) -> pd.DataFrame:
    """Read a week's cleaned dataset, falling back to the xlsx that earlier weeks were saved as."""
    path = weekly_data_path(monday_str)
    if path.exists():
        return pd.read_parquet(path, columns=columns)
    return pd.read_excel(path.with_suffix(".xlsx"), usecols=columns)

def format_seconds(seconds: float) -> str:
    minutes, secs = divmod(seconds, 60)
    return f"{int(minutes)}m {secs:04.1f}s" if minutes else f"{secs:.1f}s"

@contextmanager
def timed(label: str, timings: dict | None = None, indent: str = "  "):
    """Print how long the block took (even if it raises). If timings is given, the
    elapsed seconds are also stored under label so a summary can be printed later."""
    start = time.perf_counter()
    try:
        yield
    finally:
        elapsed = time.perf_counter() - start
        if timings is not None:
            timings[label] = elapsed
        print(f"{indent}⏱ {label}: {format_seconds(elapsed)}")

def get_monday_str() -> str: 
    today = datetime.date.today()
    monday = today - datetime.timedelta(days=today.weekday())
    return monday.strftime("%Y-%m-%d")

def google_sheet_to_dataframe(tab_name: str, sheet_id: str) -> pd.DataFrame: 
    tab_name_encoded = quote(tab_name)
    sheet_url = (
        f"https://docs.google.com/spreadsheets/d/{sheet_id}/gviz/tq?"
        f"tqx=out:csv&sheet={tab_name_encoded}"
    )
    return pd.read_csv(sheet_url, encoding="utf-8")

def get_cell_list(df: pd.DataFrame, index: str, column: str) -> list: 
    cell = str(df.loc[index][column])
    if cell == "": 
        return []  # return empty list so downstream .isin() calls don't get a stray string
    temp = cell.strip().split(",")
    return [s.strip() for s in temp]

def get_spreadsheet_url(monday_str: str | None = None) -> str | None:
    """URL of the Google Sheet for the week starting monday_str, or the most recent week's if None."""
    if not SPREADSHEET_LINKS_PATH.exists():
        return None
    links = pd.read_csv(SPREADSHEET_LINKS_PATH, dtype=str)
    if monday_str is not None:
        links = links[links["week"] == monday_str]
    if links.empty:
        return None
    return links.sort_values("week")["url"].iloc[-1]

def save_spreadsheet_url(monday_str: str, url: str) -> None:
    """Record the Google Sheet for the week starting monday_str, replacing any earlier sheet for that week."""
    links = pd.DataFrame([{
        "week": monday_str,
        "url": url,
        "created_at": datetime.datetime.now().isoformat(timespec="seconds"),
    }])
    if SPREADSHEET_LINKS_PATH.exists():
        old_links = pd.read_csv(SPREADSHEET_LINKS_PATH, dtype=str)
        links = pd.concat([old_links[old_links["week"] != monday_str], links], ignore_index=True)
    links.sort_values("week").to_csv(SPREADSHEET_LINKS_PATH, index=False)

def get_new_model_url(monday_str: str) -> str | None:
    """URL of the week's new-model sheet (the copy filled by new_model_sheet.py), or None if it has none."""
    if not SPREADSHEET_LINKS_PATH.exists():
        return None
    links = pd.read_csv(SPREADSHEET_LINKS_PATH, dtype=str)
    if "new_model_url" not in links:
        return None
    hit = links.loc[links["week"] == monday_str, "new_model_url"].dropna()
    return hit.iloc[-1] if len(hit) else None

def save_new_model_url(monday_str: str, url: str) -> None:
    """Record the week's new-model sheet next to its default sheet (the week's row must already exist)."""
    links = pd.read_csv(SPREADSHEET_LINKS_PATH, dtype=str)
    if "new_model_url" not in links:
        links["new_model_url"] = pd.NA
    links.loc[links["week"] == monday_str, "new_model_url"] = url
    links.to_csv(SPREADSHEET_LINKS_PATH, index=False)
