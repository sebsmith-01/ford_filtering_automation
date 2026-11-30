"""Autovalidation v2.5 — scores every vehicle tab with gpt-4o-mini.

Ported from Autovalidation_V2.5.ipynb. Compared with v1 it packs several mentions into
one request, puts the fixed instructions in the system message so OpenAI caches them,
scores each distinct verbatim once, shares one HTTP session, honours Retry-After, and
writes back only the 5 output columns.

    python weekly_processing/autovalidation.py                    # live API (pipeline default)
    python weekly_processing/autovalidation.py --batch submit     # Batch API: half price, within 24h
    python weekly_processing/autovalidation.py --batch status
    python weekly_processing/autovalidation.py --batch collect    # writes the sheet once finished
    python weekly_processing/autovalidation.py --compare-packing "Puma"
"""
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

to_run = []
# to_run = ["EX30"]

import argparse
import asyncio
import hashlib
import json
import logging
import os
import re
import time

import aiohttp
import pandas as pd
import requests
from dotenv import load_dotenv
from tqdm.asyncio import tqdm

from auth import get_creds
from google_sheet_processor import GoogleSheetProcessor, extract_file_id
from helper_functions import get_spreadsheet_url, format_seconds, timed

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

OPENAI_API_KEY = (os.getenv("OPENAI_API_KEY") or "").strip()

MODEL = "gpt-4o-mini"
MENTIONS_PER_CALL = 10     # mentions packed into one request. 1 = v1 behaviour.
MAX_CONCURRENT = 20        # in-flight requests. 1000 just trips the 429 rate limit.
RETRIES = 3
MAX_TEXT_CHARS = 3000      # long threads are clipped so one post cannot blow the budget
OVERWRITE = False          # False = only score rows whose output columns are blank

# USD per 1M tokens, for the cost line logged after each tab. Check the current
# OpenAI price list. Cached input is the part of the prompt served from cache.
PRICE = {"input": 0.15, "cached": 0.075, "output": 0.60}

# Batch ids from --batch submit, kept until --batch collect: {spreadsheet_id: {tab: batch_id}}
BATCH_IDS_PATH = PROJECT_ROOT / "autovalidation_batches.json"

OUTPUT_COLS = ["validation_auto", "confidence", "reasoning", "is_malfunction_auto", "model_comparison_auto"]
VALID_LABELS = {"Hit", "Miss", "Maybe"}

# Static instructions. These go in the SYSTEM message and are byte-identical on every
# call, so OpenAI caches the prefix (prompts over 1,024 tokens) and bills it at half price.
SYSTEM_PROMPT = """
You validate social-listening mentions about cars. You receive a JSON array of
mentions, each {"id": ..., "text": ...}. Judge EACH mention on its own text only —
never let one mention influence another.

Return a JSON object {"results": [...]} with exactly one entry per input mention,
same ids, each entry having these 6 keys:
id, validation_auto, confidence, reasoning, is_malfunction_auto, model_comparison_auto.

### validation_auto — "Hit", "Miss" or "Maybe"

Hit (85-100 confidence): personal ownership, firsthand experience, or direct
interaction with the product.
  - Explicit ownership or use: "I just got my car X and drove it 500km."
  - Firsthand experience: "My infotainment screen froze yesterday."
  - Personal problem/solution: "I had a tire blowout, roadside assistance was quick."
  - Purchase decision from personal testing: "I test drove both and found the 80 much better."
  - Personal context in questions: "I noticed my trip counter resets. Is this normal?"

Miss (85-100 confidence): does NOT reflect real-world personal experience.
  - General buying advice or speculation without firsthand basis
  - Secondhand reports, market trends, or hearsay: "I read that charging speed is slower."
  - Purely technical explanations or facts with no personal tie-in
  - Hypothetical scenarios: "What if the range is worse in winter?"

Maybe (confidence <85): conflicting indicators that prevent a clear decision.
  - General praise/criticism without describing a personal experience
  - Feature/spec discussion without personal use: "Does the car support wireless CarPlay?"

### confidence
Integer 0-100: certainty in the validation_auto value.

### reasoning
ONE short sentence, at most 20 words.

### is_malfunction_auto — boolean. Stay SKEPTICAL.
TRUE only when:
  - The speaker explicitly states something is broken, not working, failed or malfunctioning.
  - A concrete defect is described from firsthand experience ("my screen froze and
    never recovered", "the door handle stopped working").
  - A repair, service visit or warranty claim is mentioned because of a defect.
FALSE when:
  - The issue was resolved ("it froze but a reboot fixed it").
  - The speaker is speculating, asking hypothetically, or reporting hearsay.
  - It is a quirk, preference or minor annoyance rather than a failure.
  - No defect is mentioned, or the speaker is unsure it is actually broken.

### model_comparison_auto — boolean.
TRUE when the speaker compares this vehicle to a previous or different model they
owned or drove ("compared to my old Model 3", "coming from a Model Y"), mentions
switching or upgrading from another model or brand, or directly contrasts features,
performance or experience between two models.
FALSE when no other model or prior vehicle is mentioned, or a model name appears
only as a general reference with no comparison or ownership signal.

### Examples (one mention each)
"I test drove the car X and found the suspension too stiff."
-> {"validation_auto": "Hit", "confidence": 92, "reasoning": "Direct firsthand test drive experience.", "is_malfunction_auto": false, "model_comparison_auto": false}

"My door handle completely stopped working. Dealer confirmed it needs replacement."
-> {"validation_auto": "Hit", "confidence": 97, "reasoning": "Confirmed hardware failure with dealer involvement.", "is_malfunction_auto": true, "model_comparison_auto": false}

"Coming from a Model 3, the acceleration on the X is insane."
-> {"validation_auto": "Hit", "confidence": 95, "reasoning": "Firsthand experience with explicit prior model comparison.", "is_malfunction_auto": false, "model_comparison_auto": true}

"My screen froze yesterday but rebooting fixed it completely."
-> {"validation_auto": "Hit", "confidence": 90, "reasoning": "Personal experience; issue was self-resolved.", "is_malfunction_auto": false, "model_comparison_auto": false}

"I read that the charging speed is slower than expected."
-> {"validation_auto": "Miss", "confidence": 88, "reasoning": "Secondhand information, no personal experience.", "is_malfunction_auto": false, "model_comparison_auto": false}

Output ONLY the JSON object {"results": [...]}, one entry per input id.
""".strip()

OPENAI_BASE = "https://api.openai.com/v1"
API_URL = f"{OPENAI_BASE}/chat/completions"
AUTH = {"Authorization": f"Bearer {OPENAI_API_KEY}"}
HEADERS = {**AUTH, "Content-Type": "application/json"}


# ── scoring engine ────────────────────────────────────────────────────────

def norm_text(s):
    return re.sub(r"\s+", " ", str(s or "")).strip()


def text_key(s):
    """Same verbatim -> same key, so a mention repeated across rows is scored once."""
    return hashlib.sha1(norm_text(s).lower().encode("utf-8")).hexdigest()[:16]


def is_valid(r):
    return isinstance(r, dict) and r.get("validation_auto") in VALID_LABELS


def new_usage():
    return {"calls": 0, "input": 0, "cached": 0, "output": 0}


def build_payload(items):
    """items: list of (short_id, text). The request body, shared by the live and
    Batch API paths so both send exactly the same prompt."""
    user_msg = json.dumps([{"id": i, "text": t} for i, t in items], ensure_ascii=False)
    return {
        "model": MODEL,
        "messages": [{"role": "system", "content": SYSTEM_PROMPT},
                     {"role": "user", "content": user_msg}],
        "temperature": 0,
        "seed": 42,
        # sized to the batch: ~60 tokens per verdict plus headroom, so a runaway
        # answer cannot bill freely
        "max_tokens": 90 * len(items) + 50,
        "response_format": {"type": "json_object"},
    }


def add_usage(usage, u):
    u = u or {}
    usage["calls"] += 1
    usage["input"] += u.get("prompt_tokens", 0)
    usage["cached"] += (u.get("prompt_tokens_details") or {}).get("cached_tokens", 0) or 0
    usage["output"] += u.get("completion_tokens", 0)


def parse_results(content):
    out = json.loads(content)
    return {str(x.get("id")): x for x in out.get("results", []) if isinstance(x, dict)}


async def call_openai(session, sem, items, usage):
    """items: list of (short_id, text). Returns {short_id: result_dict}."""
    payload = build_payload(items)
    for attempt in range(RETRIES + 1):
        try:
            async with sem:
                async with session.post(API_URL, headers=HEADERS, json=payload) as r:
                    if r.status == 200:
                        data = await r.json()
                        add_usage(usage, data.get("usage"))
                        return parse_results(data["choices"][0]["message"]["content"])
                    body = (await r.text())[:300]
                    retryable = r.status in (429, 500, 502, 503, 504)
                    wait = float(r.headers.get("retry-after") or 2 ** attempt)
            if not retryable or attempt == RETRIES:
                logger.error("HTTP %s: %s", r.status, body)
                return {}
            logger.warning("OpenAI HTTP %s, retrying in %.0fs (attempt %d)", r.status, wait, attempt + 1)
            await asyncio.sleep(wait)          # sleep OUTSIDE the semaphore
        except (aiohttp.ClientError, asyncio.TimeoutError, json.JSONDecodeError, KeyError) as e:
            if attempt == RETRIES:
                logger.error("Request failed after %d attempts: %s", RETRIES + 1, type(e).__name__)
                return {}
            await asyncio.sleep(2 ** attempt)
    return {}


async def score_texts(texts, per_call, usage):
    """texts: {key: text}. One shared HTTP session for the whole run. Anything a
    packed call drops or garbles is retried one mention at a time."""
    sem = asyncio.Semaphore(MAX_CONCURRENT)
    results = {}
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=120)) as session:

        async def run(chunk):
            got = await call_openai(session, sem,
                                    [(str(i + 1), texts[k]) for i, k in enumerate(chunk)], usage)
            return {k: got.get(str(i + 1)) for i, k in enumerate(chunk)}

        keys = list(texts)
        chunks = [keys[i:i + per_call] for i in range(0, len(keys), per_call)]
        for part in await tqdm.gather(*[run(c) for c in chunks], desc=f"Calls x{per_call}"):
            results.update(part)

        missing = [k for k in keys if not is_valid(results.get(k))]
        if missing and per_call > 1:
            logger.info("Retrying %d mentions singly.", len(missing))
            for part in await tqdm.gather(*[run([k]) for k in missing], desc="Retry x1"):
                results.update(part)
    return results


def clean_result(r):
    if not is_valid(r):
        return {c: "" for c in OUTPUT_COLS}
    try:
        conf = int(r.get("confidence"))
    except (TypeError, ValueError):
        conf = ""
    return {
        "validation_auto": r["validation_auto"],
        "confidence": conf,
        "reasoning": str(r.get("reasoning", "")).strip(),
        "is_malfunction_auto": bool(r.get("is_malfunction_auto")),
        "model_comparison_auto": bool(r.get("model_comparison_auto")),
    }


def report_cost(name, usage, rows, unique, discount=1.0):
    fresh = usage["input"] - usage["cached"]
    cost = discount * (fresh * PRICE["input"] + usage["cached"] * PRICE["cached"]
                       + usage["output"] * PRICE["output"]) / 1e6
    logger.info("%s: %d rows -> %d unique texts -> %d API calls | tokens in %s "
                "(cached %s) out %s | ~$%.3f",
                name, rows, unique, usage["calls"], f"{usage['input']:,}",
                f"{usage['cached']:,}", f"{usage['output']:,}", cost)


# ── sheet I/O ─────────────────────────────────────────────────────────────

def mention_text(df):
    """Verbatim by header name, not by position, so inserting a column upstream does
    not break it: translated_text, then post_text, then column 11 as a last resort."""
    text = pd.Series("", index=df.index)
    for col in ("translated_text", "post_text"):
        if col in df.columns:
            text = text.where(text.map(norm_text) != "", df[col])
    if (text.map(norm_text) == "").all() and len(df.columns) > 10:
        text = df.iloc[:, 10]
    return text.map(norm_text).str.slice(0, MAX_TEXT_CHARS)


def sheet_safe(v):
    """Output columns are written USER_ENTERED (so confidence and the booleans land as
    numbers and TRUE/FALSE), which would read text starting with = + - @ as a formula."""
    if isinstance(v, str) and v[:1] in ("=", "+", "-", "@"):
        return "'" + v
    return v


def write_output_columns(sheet, tab_name, df):
    """Write back ONLY the 5 output columns. v1 rewrote the whole tab, including a
    'prompt' column holding the full ~4.7k-character prompt on every row."""
    sheet.write_columns(tab_name, {c: [sheet_safe(v) for v in df[c].tolist()] for c in OUTPUT_COLS})


# ── one tab ───────────────────────────────────────────────────────────────

def prepare_tab(sheet, tab_name, overwrite):
    """Read a tab and work out what needs scoring. Returns (df, keys, unique): keys
    maps each row to its text key, unique maps each key to the text sent to the model."""
    df = sheet.read_tab(tab_name)
    if df.empty:
        logger.warning("%s is empty.", tab_name)
        return df, pd.Series(dtype=object), {}

    text = mention_text(df)

    for c in OUTPUT_COLS:
        if c not in df.columns:
            df[c] = ""
        df[c] = df[c].astype(object)     # holds ints/bools as well as text
    done = df[OUTPUT_COLS].apply(lambda s: s.astype(str).str.strip() != "").all(axis=1)
    todo = (text != "") & (overwrite | ~done)

    keys = text[todo].map(text_key)
    unique = dict(zip(keys, text[todo]))        # dict keeps one text per key
    logger.info("%s: %d rows, %d to score, %d unique texts (%d duplicates skipped)",
                tab_name, len(df), int(todo.sum()), len(unique), int(todo.sum()) - len(unique))
    return df, keys, unique


def apply_results(sheet, tab_name, df, keys, unique, results):
    cleaned = {k: clean_result(results.get(k)) for k in unique}
    for idx, k in keys.items():
        for c in OUTPUT_COLS:
            df.at[idx, c] = cleaned[k][c]

    failed = sum(1 for k in unique if cleaned[k]["validation_auto"] == "")
    if failed:
        logger.warning("%s: %d texts got no valid answer and were left blank — re-run "
                       "autovalidation.py (without --overwrite) to retry just those.", tab_name, failed)
    write_output_columns(sheet, tab_name, df)
    return df


def run_tab(sheet, tab_name, per_call=MENTIONS_PER_CALL, overwrite=OVERWRITE):
    """Live API: results in minutes, full price."""
    t0 = time.perf_counter()
    df, keys, unique = prepare_tab(sheet, tab_name, overwrite)
    t_read = time.perf_counter() - t0
    if not unique:
        logger.info("%s timings: read %s (nothing to score)", tab_name, format_seconds(t_read))
        return df
    usage = new_usage()
    t0 = time.perf_counter()
    results = asyncio.run(score_texts(unique, per_call, usage))
    t_score = time.perf_counter() - t0
    t0 = time.perf_counter()
    df = apply_results(sheet, tab_name, df, keys, unique, results)
    t_write = time.perf_counter() - t0
    report_cost(tab_name, usage, len(keys), len(unique))
    logger.info("%s timings: read %s | score %s | write %s", tab_name,
                format_seconds(t_read), format_seconds(t_score), format_seconds(t_write))
    return df


# ── Batch API (half price, results within 24h — usually much sooner) ──────
# submit_batch uploads the job; collect_batch writes the sheet once it has finished.
# Nothing is written until collect, so the tab must not be re-scored in between.
# Use the same overwrite setting for submit and collect.

def _get(path, **kw):
    r = requests.get(f"{OPENAI_BASE}{path}", headers=AUTH, timeout=120, **kw)
    r.raise_for_status()
    return r


def submit_batch(sheet, tab_name, per_call=MENTIONS_PER_CALL, overwrite=OVERWRITE):
    _, _, unique = prepare_tab(sheet, tab_name, overwrite)
    if not unique:
        print(f"  {tab_name}: nothing to score.")
        return None

    ks = list(unique)
    lines = []
    for n in range(0, len(ks), per_call):
        chunk = ks[n:n + per_call]
        items = [(str(i + 1), unique[k]) for i, k in enumerate(chunk)]
        lines.append(json.dumps({"custom_id": f"c{n // per_call}", "method": "POST",
                                 "url": "/v1/chat/completions",
                                 "body": build_payload(items)}, ensure_ascii=False))

    up = requests.post(f"{OPENAI_BASE}/files", headers=AUTH, timeout=300,
                       data={"purpose": "batch"},
                       files={"file": ("autoval.jsonl", "\n".join(lines).encode("utf-8"))})
    up.raise_for_status()
    b = requests.post(f"{OPENAI_BASE}/batches", headers=AUTH, timeout=120, json={
        "input_file_id": up.json()["id"],
        "endpoint": "/v1/chat/completions",
        "completion_window": "24h",
        "metadata": {"sheet": tab_name[:500]},
    })
    b.raise_for_status()
    batch_id = b.json()["id"]
    print(f"  {tab_name}: submitted {len(lines)} requests for {len(unique)} texts ({batch_id})")
    return batch_id


def batch_status(batch_id):
    b = _get(f"/batches/{batch_id}").json()
    rc = b.get("request_counts") or {}
    print(f"  {batch_id}: {b['status']} — {rc.get('completed', 0)}/{rc.get('total', 0)} done, "
          f"{rc.get('failed', 0)} failed")
    return b


def collect_batch(sheet, tab_name, batch_id, overwrite=OVERWRITE):
    """Returns the scored DataFrame, or None if the batch has not finished yet."""
    b = batch_status(batch_id)
    if b["status"] != "completed":
        return None

    # Which texts went into each request is recovered from the uploaded input
    # file itself, so nothing else has to be kept between submit and collect.
    sent = {}
    for line in _get(f"/files/{b['input_file_id']}/content").text.splitlines():
        if line.strip():
            req = json.loads(line)
            sent[req["custom_id"]] = json.loads(req["body"]["messages"][1]["content"])

    usage = new_usage()
    results = {}
    if b.get("output_file_id"):
        for line in _get(f"/files/{b['output_file_id']}/content").text.splitlines():
            if not line.strip():
                continue
            row = json.loads(line)
            resp = row.get("response") or {}
            if resp.get("status_code") != 200:
                continue
            body = resp["body"]
            add_usage(usage, body.get("usage"))
            try:
                got = parse_results(body["choices"][0]["message"]["content"])
            except (json.JSONDecodeError, KeyError):
                continue
            for item in sent.get(row["custom_id"], []):
                results[text_key(item["text"])] = got.get(str(item["id"]))

    df, keys, unique = prepare_tab(sheet, tab_name, overwrite)

    # Anything the batch dropped (or text edited since submitting) is scored
    # live, one at a time, at full price.
    missing = {k: t for k, t in unique.items() if not is_valid(results.get(k))}
    live = new_usage()
    if missing:
        logger.info("%d texts not answered by the batch — scoring them live.", len(missing))
        results.update(asyncio.run(score_texts(missing, 1, live)))

    df = apply_results(sheet, tab_name, df, keys, unique, results)
    report_cost(f"{tab_name} (batch)", usage, len(keys), len(unique), discount=0.5)
    if missing:
        report_cost(f"{tab_name} (live top-up)", live, len(missing), len(missing))
    return df


def _load_batch_ids():
    return json.loads(BATCH_IDS_PATH.read_text()) if BATCH_IDS_PATH.exists() else {}


def _save_batch_ids(all_ids):
    BATCH_IDS_PATH.write_text(json.dumps(all_ids, indent=2))


# ── optional check ────────────────────────────────────────────────────────

def compare_packing(sheet, tab_name, n=200, per_call=MENTIONS_PER_CALL):
    """Check that packing mentions does not change the verdicts. Scores the same texts
    singly and packed (no sheet writes) and prints how often they agree."""
    texts = mention_text(sheet.read_tab(tab_name))
    texts = texts[texts != ""].drop_duplicates()
    texts = texts.sample(min(n, len(texts)), random_state=1)
    sample = {text_key(t): t for t in texts}

    u1, uN = new_usage(), new_usage()
    single = asyncio.run(score_texts(sample, 1, u1))
    packed = asyncio.run(score_texts(sample, per_call, uN))

    both = [k for k in sample if is_valid(single.get(k)) and is_valid(packed.get(k))]
    agree = sum(single[k]["validation_auto"] == packed[k]["validation_auto"] for k in both)
    print(f"validation_auto agreement: {agree}/{len(both)} ({100 * agree / max(len(both), 1):.1f}%)")
    report_cost("single", u1, len(sample), len(sample))
    report_cost(f"packed x{per_call}", uN, len(sample), len(sample))


# ── entry point ───────────────────────────────────────────────────────────

def resolve_spreadsheet_id(spreadsheet_id: str | None) -> str:
    if spreadsheet_id is not None:
        return spreadsheet_id
    url = get_spreadsheet_url()
    if url is None:
        raise FileNotFoundError("No spreadsheet recorded in spreadsheet_links.csv — run google_sheet_editing.py first")
    return extract_file_id(url)


def main(spreadsheet_id: str | None = None, batch: str | None = None, overwrite: bool = OVERWRITE):
    """Run autovalidation on all vehicle tabs. spreadsheet_id can be passed directly
    from the pipeline or will fall back to the most recent week in spreadsheet_links.csv.
    batch=None scores live; "submit" / "status" / "collect" use the Batch API instead."""
    if not OPENAI_API_KEY:
        raise RuntimeError("OPENAI_API_KEY is not set in .env")
    spreadsheet_id = resolve_spreadsheet_id(spreadsheet_id)

    creds = get_creds()
    sheet = GoogleSheetProcessor(spreadsheet_id, creds)

    vehicle_ids = pd.read_csv(PROJECT_ROOT / "vehicle_ids.csv")
    tabs_to_process = to_run or vehicle_ids["vehicle_name"].tolist()

    if batch is None:
        for tab_name in tabs_to_process:
            print(f"Processing tab: {tab_name}")
            with timed(tab_name):
                run_tab(sheet, tab_name, overwrite=overwrite)
        print("Autovalidation complete. Only the 5 output columns were written back.")
        return

    all_ids = _load_batch_ids()
    batch_ids = all_ids.get(spreadsheet_id, {})

    if batch == "submit":
        for tab_name in tabs_to_process:
            batch_id = submit_batch(sheet, tab_name, overwrite=overwrite)
            if batch_id:
                batch_ids[tab_name] = batch_id
        all_ids[spreadsheet_id] = batch_ids
        _save_batch_ids(all_ids)
        print(f"Batch ids saved to {BATCH_IDS_PATH.name}. Run with --batch collect once they finish.")

    elif batch == "status":
        for tab_name, batch_id in batch_ids.items():
            print(tab_name)
            batch_status(batch_id)

    elif batch == "collect":
        if not batch_ids:
            print("No submitted batches recorded for this spreadsheet.")
            return
        for tab_name, batch_id in list(batch_ids.items()):
            print(f"Collecting tab: {tab_name}")
            if collect_batch(sheet, tab_name, batch_id, overwrite=overwrite) is not None:
                del batch_ids[tab_name]
        all_ids[spreadsheet_id] = batch_ids
        if not batch_ids:
            del all_ids[spreadsheet_id]
        _save_batch_ids(all_ids)
        if batch_ids:
            print(f"Still pending: {', '.join(batch_ids)} — run --batch collect again later.")

    else:
        raise ValueError(f"Unknown batch mode: {batch!r}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--spreadsheet-id", help="defaults to the latest week in spreadsheet_links.csv")
    parser.add_argument("--batch", choices=["submit", "status", "collect"],
                        help="use the OpenAI Batch API (half price, results within 24h)")
    parser.add_argument("--overwrite", action="store_true",
                        help="re-score every row, not just rows with blank output columns")
    parser.add_argument("--compare-packing", metavar="TAB",
                        help="score a sample of TAB singly and packed and print agreement (no writes)")
    args = parser.parse_args()

    if args.compare_packing:
        sid = resolve_spreadsheet_id(args.spreadsheet_id)
        compare_packing(GoogleSheetProcessor(sid, get_creds()), args.compare_packing)
    else:
        main(args.spreadsheet_id, batch=args.batch, overwrite=args.overwrite)
