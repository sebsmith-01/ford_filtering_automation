import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))          # weekly_processing/ — for importing sibling scripts
sys.path.insert(0, str(ROOT.parent))   # project root — for shared modules (auth, helper_functions, etc.)

from helper_functions import timed, format_seconds
from move_files import main as run_move_files
from get_ownership_database import main as run_ownership_db
from add_facebook_names import main as run_add_facebook_names
from google_sheet_editing import main as run_google_sheet_editing
from autovalidation import main as run_autovalidation
from new_model_sheet import main as run_new_model_sheet

steps = [
    ("move_files", run_move_files),
    ("get_ownership_database", run_ownership_db),
    ("add_facebook_names", run_add_facebook_names),
    ("google_sheet_editing", run_google_sheet_editing),
    ("autovalidation", run_autovalidation),
    ("new_model_sheet", run_new_model_sheet),  # last: copies the sheet autovalidation has filled
]

step_timings: dict[str, float] = {}
start = time.perf_counter()

try:
    for name, fn in steps:
        print(f"▶ {name}")
        with timed(name, step_timings, indent=""):
            fn()
finally:
    # Printed even if a step fails, so the timings of the steps that ran aren't lost
    total = time.perf_counter() - start
    print("\nStep timings:")
    for name, seconds in step_timings.items():
        print(f"  {name:<24} {format_seconds(seconds):>10}  ({100 * seconds / total:.0f}%)")
    print(f"  {'total':<24} {format_seconds(total):>10}")

print("All done! Hooray!")
