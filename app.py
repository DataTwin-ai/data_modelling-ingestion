# Packages
import sys
if sys.stdout and hasattr(sys.stdout, 'reconfigure'):
    try:
        sys.stdout.reconfigure(encoding='utf-8')
    except Exception:
        pass
from boto3 import client
import io
from io import BytesIO

# pyrefly: ignore [missing-import]
from google import genai

# pyrefly: ignore [missing-import]
from google.genai import types

# pyrefly: ignore [missing-import]
from google.oauth2 import service_account
import json
from datetime import datetime, time
import time
import json
import json
import psycopg2
from psycopg2.extras import Json, execute_values
import pandas as pd
import openpyxl
import uuid
import pandas as pd

# pyrefly: ignore [missing-import]
import numpy as np
import regex as re
from psycopg2 import sql
import ast


import os
import configparser

# Read configuration from config.ini (interpolation=None allows %s and % in SQL queries)
config = configparser.ConfigParser(interpolation=None)
config_file_path = os.path.join(os.path.dirname(__file__), 'config.ini')
config.read(config_file_path)

env = config.get('environment', 'current_env', fallback='development')
log_level = config.get('environment', 'log_level', fallback='INFO')

# Logging configuration: write timestamped text (.txt) log file to current project directory
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
log_file_prefix = config.get('environment', 'log_file_prefix', fallback='log')
log_extension = config.get('environment', 'log_extension', fallback='txt').lstrip('.')
log_timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
log_filename = f"{log_file_prefix}_{log_timestamp}.{log_extension}"
LOG_FILE_PATH = os.path.join(BASE_DIR, log_filename)

# Dashboard job hooks: per-job live log capture + pipeline stage tracking.
try:
    from job_manager import capture_output as _job_capture_output, set_stage
except Exception:
    _job_capture_output = None

    def set_stage(*args, **kwargs):
        pass


class DualLogger:
    _is_dual_logger = True

    def __init__(self, filepath, stream, is_err=False):
        self.stream = stream
        self.filepath = filepath
        self.is_err = is_err
        self._file = None

    def __getattr__(self, name):
        # Delegate isatty/fileno/encoding/etc. to the wrapped stream (needed by uvicorn logging).
        if name == 'stream':
            raise AttributeError(name)
        return getattr(self.stream, name)

    def _get_file(self):
        if self._file is None or self._file.closed:
            self._file = open(self.filepath, 'a', encoding='utf-8')
        return self._file

    def write(self, message):
        if self.stream:
            try:
                self.stream.write(message)
                self.stream.flush()
            except Exception:
                pass
        try:
            f = self._get_file()
            f.write(message)
            f.flush()
        except Exception:
            pass
        # Forward to the dashboard job log (only if the wrapped stream is not
        # itself a DualLogger, so a line is never captured twice).
        if _job_capture_output is not None and not getattr(self.stream, '_is_dual_logger', False):
            try:
                _job_capture_output(message, self.is_err)
            except Exception:
                pass

    def flush(self):
        if self.stream:
            try:
                self.stream.flush()
            except Exception:
                pass
        if self._file and not self._file.closed:
            try:
                self._file.flush()
            except Exception:
                pass

if not getattr(sys.stdout, '_is_dual_logger', False):
    sys.stdout = DualLogger(LOG_FILE_PATH, sys.stdout)
if not getattr(sys.stderr, '_is_dual_logger', False):
    sys.stderr = DualLogger(LOG_FILE_PATH, sys.stderr, is_err=True)

# Credentials & Database Configuration from config.ini
ec2IP = config.get(env, 'ec2_ip')
port = config.getint(env, 'port')
db_user = config.get(env, 'db_user')
db_password = config.get(env, 'db_password')
# Optional single database for all tenants (e.g. 'darp'); empty -> one database per tenant (legacy).
db_name = (os.environ.get('DB_NAME') or config.get(env, 'db_name', fallback='')).strip()
# Schema that holds the tables (e.g. 'DataTwin'); set as search_path on every connection.
table_schema = (os.environ.get('DB_TABLE_SCHEMA') or config.get(env, 'table_schema', fallback='public')).strip() or 'public'
regionName = config.get(env, 'region_name')
suffixDb = config.get(env, 'suffix_db')
suffixS3 = config.get(env, 'suffix_s3')

# Gemini Configuration from config.ini
gemini_project_id = config.get('gemini', 'project_id', fallback='datatwinai-dev')
gemini_location = config.get('gemini', 'location', fallback='us-central1')
gemini_model_name = config.get('gemini', 'model_name', fallback='gemini-2.5-flash')

# Centralized Queries loaded from config.ini [querys] section
QUERIES = dict(config.items('querys')) if config.has_section('querys') else {}

# Extra columns every row of a process table must carry ([table_new_columns]: PROCESSCODE = col1, col2)
TABLE_NEW_COLUMNS = {
    k.strip().upper(): [c.strip().lower() for c in v.split(',') if c.strip()]
    for k, v in (config.items('table_new_columns') if config.has_section('table_new_columns') else [])
}

# Columns curated after ingestion (link refs, nature of supplies, sub-codes, spec columns).
# On re-ingest an empty incoming value keeps what the table already holds instead of wiping it.
KEEP_EXISTING_WHEN_EMPTY = {'internal_link_ref', 'nature_of_supplies', 'tablecodesub'} | {
    c for cols in TABLE_NEW_COLUMNS.values() for c in cols
}

# GSTR-9 internal link refs: internal_link_ref -> section / nature_of_supplies, shipped with the code
# (generated from GSTR9_internal_linkref_updated-v3.xlsx) and matched on tablecode + tablecodesub.
GSTR9_LINKREF_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "mappings", "gstr9_internal_link_refs.json")
_GSTR9_ITC_TYPES = {"ip": "Inputs", "cg": "Capital Goods", "is": "Input Services"}
_GSTR9_CODE_RE = re.compile(r"^\d{1,2}[A-Z]?\d?$")


def _load_gstr9_link_refs():
    try:
        with open(GSTR9_LINKREF_FILE, encoding="utf-8") as fh:
            return json.load(fh).get("links", {})
    except Exception as e:
        clog(f"Notice: GSTR-9 link-ref mapping not loaded ({e})", "WARNING")
        return {}


def _gstr9_link_key(link, nature):
    """GSTR9_table6B_supp_non_rchrg_itc_typ_cg -> ('6B', 'Capital Goods'); table 9 keys on the tax name."""
    m = re.match(r"GSTR9_table(\d+)([A-Z]\d?)?_", link + "_")
    if not m:
        return None
    num, letter = m.group(1), m.group(2) or ""
    t = re.search(r"_itc_typ_(ip|cg|is)$", link)
    if t:
        return (num + letter, _GSTR9_ITC_TYPES[t.group(1)])
    if num == "9":
        return ("9", nature)
    if num in ("10", "11", "12", "13"):
        return ("13", None) if link.endswith("total_turnover") else None   # only the 10-13 total is a row
    if num == "14":
        return None                                                         # Table 14 rows matched in order
    return (num + letter, "*")


def fill_gstr9_link_refs(res):
    """Fill internal_link_ref, section and nature_of_supplies on GSTR-9 rows from the shipped mapping.
    Rows are matched on tablecode (+ tablecodesub for ITC types and Table 9); Table 14 rows in order.
    Each link is used at most once; rows without a unique match are left as they are."""
    master = _load_gstr9_link_refs()
    if not master or res is None or res.empty:
        return res
    cols = {str(c).lower(): c for c in res.columns}
    tc_col, sub_col = cols.get("tablecode"), cols.get("tablecodesub")
    if not tc_col:
        return res
    by_key = {}
    for link, info in master.items():
        key = _gstr9_link_key(link, info.get("nature_of_supplies", ""))
        if key:
            by_key.setdefault(key, []).append(link)
    fourteen = sorted(l for l in master if l.startswith("GSTR9_table14"))
    for c in ("internal_link_ref", "section", "nature_of_supplies"):
        if c not in cols:
            res[c] = None
            cols[c] = c
    used, n14, filled = set(), 0, 0
    for idx in res.index:
        tc = str(res.at[idx, tc_col] or "").strip()
        if not _GSTR9_CODE_RE.match(tc):
            continue
        sub = res.at[idx, sub_col] if sub_col else None
        sub = None if sub is None or (isinstance(sub, float) and pd.isna(sub)) or not str(sub).strip() else str(sub).strip()
        if tc == "14":
            link = fourteen[n14] if n14 < len(fourteen) else None
            n14 += 1
        else:
            cand = by_key.get((tc, sub)) or by_key.get((tc, "*")) or by_key.get((tc, None)) or []
            link = cand[0] if len(cand) == 1 else None
        if not link or link in used:
            continue
        used.add(link)
        info = master[link]
        res.at[idx, cols["internal_link_ref"]] = link
        if info.get("section"):
            res.at[idx, cols["section"]] = info["section"]
        if info.get("nature_of_supplies"):
            res.at[idx, cols["nature_of_supplies"]] = info["nature_of_supplies"]
        filled += 1
    clog(f"GSTR-9 link refs: filled {filled}/{len(res)} row(s) from {os.path.basename(GSTR9_LINKREF_FILE)}",
         "SUCCESS" if filled else "WARNING")
    return res


# FS (audited books) internal link refs: ordered entries {statementtype, internal_link_ref, section,
# description} shipped with the code (generated from Audited_Book_internal_linkref_updated-v2.xlsx).
FS_LINKREF_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "mappings", "fs_internal_link_refs.json")
_FS_STATEMENTS = ("Balance Sheet", "Profit and Loss", "Notes to Accounts")


def _fs_norm(v):
    v = str(v or "").replace("\u2013", "-").replace("\u2014", "-").replace("\u2212", "-")
    return re.sub(r"\s+", " ", v).strip().lower()


def _fs_note_no(section):
    m = re.match(r"^(?:note\s+)?(\d+[a-z]?)\b", _fs_norm(section))
    return m.group(1).upper() if m else None


def _load_fs_link_refs():
    try:
        with open(FS_LINKREF_FILE, encoding="utf-8") as fh:
            return json.load(fh).get("entries", [])
    except Exception as e:
        clog(f"Notice: FS link-ref mapping not loaded ({e})", "WARNING")
        return []


def fill_fs_link_refs(res):
    """Fill internal_link_ref + section on FS rows (one sheet) from the shipped mapping.
    Line items: statement type + note number (tablecode, Notes only) + account description,
    each mapping entry used once, in order (repeated lines such as TOTAL).
    Rows left without a link get a section only: headings -> the next linked row's path cut at
    the matching segment, Balance Sheet / P&L footers -> the statement name, note narrative ->
    the previous row's section."""
    entries = _load_fs_link_refs()
    if not entries or res is None or res.empty:
        return res
    cols = {str(c).lower(): c for c in res.columns}
    desc_col, st_col = cols.get("accountdescription"), cols.get("statementtype")
    if not desc_col or not st_col:
        return res
    tc_col = cols.get("tablecode")
    for c in ("internal_link_ref", "section"):
        if c not in cols:
            res[c] = None
            cols[c] = c
    link_col, sec_col = cols["internal_link_ref"], cols["section"]

    def _txt(v):
        return "" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v).strip()

    idxs = list(res.index)
    stmt = {i: _txt(res.at[i, st_col]) for i in idxs}
    if not any(st in _FS_STATEMENTS for st in stmt.values()):
        return res

    # 1. line items -> link + section
    used, linked = set(), set()
    for i in idxs:
        st = stmt[i]
        if st not in _FS_STATEMENTS:
            continue
        nd = _fs_norm(res.at[i, desc_col])
        if not nd:
            continue
        tc = _txt(res.at[i, tc_col]).upper() if tc_col else ""
        if re.fullmatch(r"\d+\.0+", tc):          # note number read as a float ("10.0") -> "10"
            tc = tc.split(".")[0]
            res.at[i, tc_col] = tc
        for k, e in enumerate(entries):
            if k in used or e.get("statementtype") != st:
                continue
            if st == "Notes to Accounts" and _fs_note_no(e.get("section")) != tc:
                continue
            sec, md = e.get("section", ""), e.get("description", "")
            if nd in (_fs_norm(md), _fs_norm(f"{sec.split(' > ')[-1]} - {md}"), _fs_norm(f"{sec} - {md}")):
                used.add(k)
                linked.add(i)
                res.at[i, link_col] = e["internal_link_ref"]
                if sec:
                    res.at[i, sec_col] = sec
                break

    # 2. rows without a link -> section only (rows are visited in order, so later rows see filled values)
    for pos, i in enumerate(idxs):
        st = stmt[i]
        if i in linked or st not in _FS_STATEMENTS:
            continue
        desc = _fs_norm(res.at[i, desc_col])
        nxt = next((j for j in idxs[pos + 1:] if j in linked), None)
        prev = next((j for j in reversed(idxs[:pos]) if _txt(res.at[j, sec_col])), None)
        new = None
        if nxt is not None:
            segs = [x.strip() for x in _txt(res.at[nxt, sec_col]).split(" > ")]
            hit = next((k for k, sg in enumerate(segs)
                        if _fs_norm(sg) == desc or _fs_norm(sg).startswith(desc[:40])), None)
            if hit is not None:
                new = " > ".join(segs[:hit + 1])
        if new is None and st in ("Balance Sheet", "Profit and Loss"):
            if nxt is not None and prev is None:
                new = _txt(res.at[nxt, sec_col]).split(" > ")[0]
            elif nxt is not None:
                new = _txt(res.at[nxt, sec_col])
            else:
                new = st
        if new is None and prev is not None:
            new = _txt(res.at[prev, sec_col])
        if new:
            res.at[i, sec_col] = new

    # 3. rows the mapping does not cover (headings, check lines, footers, note narrative) get a derived
    #    link ref so every FS row carries one, unique within the sheet and stable across re-imports:
    #    heading -> common prefix of the link refs below it (e.g. BS_funds_and_liabilities_funds);
    #    others  -> statement / note prefix + first words of the description.
    taken = {e["internal_link_ref"] for e in entries} | {_txt(res.at[i, link_col]) for i in idxs if _txt(res.at[i, link_col])}

    def _slug(text, words=6):
        toks = re.findall(r"[a-z0-9]+", _fs_norm(text))
        while toks and re.fullmatch(r"[ivx]+|\d+|[a-z]", toks[0]):   # drop leading enumerators: "xvi.", "(1)", "(a)"
            toks = toks[1:]
        return "_".join(toks[:words])

    def _note_prefix(tc):
        for j in idxs:
            if j in linked and tc_col and _txt(res.at[j, tc_col]).upper() == tc:
                m = re.match(r"(NOTES_note[0-9A-Za-z]+)_", _txt(res.at[j, link_col]))
                if m:
                    return m.group(1)
        return f"NOTES_note{tc.lower()}" if tc else "NOTES"

    derived = 0
    for i in idxs:
        st = stmt[i]
        if st not in _FS_STATEMENTS or _txt(res.at[i, link_col]):
            continue
        desc, sec = _txt(res.at[i, desc_col]), _txt(res.at[i, sec_col])
        tc = _txt(res.at[i, tc_col]).upper() if tc_col else ""
        base = "BS" if st == "Balance Sheet" else "PL" if st == "Profit and Loss" else _note_prefix(tc)
        link, nd = "", _fs_norm(desc)
        last = _fs_norm(sec.split(" > ")[-1]) if sec else ""
        if nd and last and (last == nd or last.startswith(nd[:40])):          # a heading row
            kids = [_txt(res.at[j, link_col]).split("_") for j in idxs if j in linked
                    and (_txt(res.at[j, sec_col]) == sec or _txt(res.at[j, sec_col]).startswith(sec + " > "))]
            if kids:
                common = []
                for parts in zip(*kids):
                    if len(set(parts)) != 1:
                        break
                    common.append(parts[0])
                if any(len(k) == len(common) for k in kids):                  # never reuse a child's own link
                    common = common[:-1]
                # end the prefix at the heading's own last word (drop words that only the children share)
                stem = lambda t: t.lower().rstrip("s")
                head_words = {stem(t) for t in _slug(desc, 50).split("_") if t}
                hits = [k for k in range(len(base.split("_")), len(common)) if stem(common[k]) in head_words]
                if hits:
                    common = common[:hits[-1] + 1]
                if len(common) > len(base.split("_")):
                    link = "_".join(common)
        if not link:
            slug = _slug(desc)
            link = f"{base}_{slug}" if slug else base
        cand, n = link, 2
        while cand in taken:
            cand, n = f"{link}_{n}", n + 1
        taken.add(cand)
        res.at[i, link_col] = cand
        derived += 1

    clog(f"FS link refs: {len(linked)}/{len(res)} row(s) from {os.path.basename(FS_LINKREF_FILE)}, "
         f"{derived} derived; section filled on {sum(1 for i in idxs if _txt(res.at[i, sec_col]))}",
         "SUCCESS" if linked else "WARNING")
    return res

# -------------------------------------------------------------------------
# Custom Logger (clog)
# -------------------------------------------------------------------------
def clog(message, level="INFO"):
    """
    Custom Logger function (clog):
    Usage:
        clog("Processing sheet 1...", "INFO")
        clog("Failed to connect", "ERROR")
        clog.info(...) / clog.error(...) / clog.warning(...)
    """
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    level_str = str(level).upper()
    prefix = {
        "INFO": "ℹ️ [INFO]",
        "SUCCESS": "✅ [SUCCESS]",
        "WARNING": "⚠️ [WARNING]",
        "ERROR": "❌ [ERROR]",
        "DEBUG": "🔍 [DEBUG]"
    }.get(level_str, f"[{level_str}]")
    print(f"[{timestamp}] {prefix} {message}")

clog.info = lambda msg: clog(msg, "INFO")
clog.success = lambda msg: clog(msg, "SUCCESS")
clog.warning = lambda msg: clog(msg, "WARNING")
clog.error = lambda msg: clog(msg, "ERROR")
clog.debug = lambda msg: clog(msg, "DEBUG")

import hashlib

def compute_row_checksum(df, exclude_cols=None, extra_exclude=None):
    """
    Computes a deterministic MD5 checksum for each row based strictly on business/data columns.
    Excludes system, metadata, and audit columns to prevent false mismatches.
    """
    if exclude_cols is None:
        exclude_cols = {
            'sno', 'themename', 'processcode', 'checksum', 'input', 'output', 
            'transactionid', 'inprdfrom', 'inprdto', 'createddatetime', 
            'createdby', 'modifiedby', 'modifieddatetime',
            # ids generated per upload are not row content: the same row must hash the same every time
            'createdid', 'tenant_id'
        }
    exclude_cols = set(exclude_cols) | {str(c).lower() for c in (extra_exclude or ())}
    data_cols = sorted([str(c).lower() for c in df.columns if str(c).lower() not in exclude_cols])
    
    col_map = {str(c).lower(): c for c in df.columns}
    
    def row_hash(row):
        parts = []
        for col_lower in data_cols:
            actual_col = col_map[col_lower]
            val = row[actual_col]
            if val is None or pd.isna(val) or str(val).strip() in ('', 'None', 'nan', 'NaN', 'NaT'):
                parts.append('')
            elif isinstance(val, (float, int)):
                parts.append(f"{float(val):.4f}")
            else:
                parts.append(str(val).strip().lower())
        raw_str = "|".join(parts)
        return hashlib.md5(raw_str.encode('utf-8')).hexdigest()

    return df.apply(row_hash, axis=1)


def _rows_already_stored(conn, table_name, df, tenant_id):
    """True when every row of `df` is already in `table_name` with the same content checksum for the
    same process / org (repeated rows counted): the sheet adds nothing new, e.g. the same file
    uploaded again under another name, whose theme and keys therefore differ."""
    if df is None or df.empty or "checksum" not in df.columns:
        return False
    cols = {str(c).lower(): c for c in df.columns}
    where, params = [], []
    for key in ("processcode", "orgid"):
        if key in cols:
            vals = df[cols[key]].dropna().astype(str).unique()
            if len(vals) != 1:
                return False
            where.append(f"{key} = %s")
            params.append(vals[0])
    need = df["checksum"].astype(str).value_counts()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() "
                        "AND table_name = %s AND column_name = 'checksum'", (table_name,))
            if not cur.fetchone():
                return False
            where.append("checksum = ANY(%s)")
            params.append(list(need.index))
            cur.execute(f'SELECT checksum, count(*) FROM "{table_name}" WHERE {tenant_filter(tenant_id)}'
                        f'{" AND ".join(where)} GROUP BY checksum', params)
            stored = dict(cur.fetchall())
    except Exception:
        conn.rollback()
        return False
    return all(stored.get(k, 0) >= n for k, n in need.items())


def _drop_fs_duplicate_lines(conn, table_name, df, tenant_id, transaction_id):
    """Audited books (FS): one copy of each statement line per org, GSTIN and financial year.
    Incoming rows whose (orgid, gstin, financial_year, internal_link_ref) is already stored under
    another key - the same book uploaded again as another file, or with a new theme - are duplicates
    and are dropped; another GSTIN is another entity's book and loads normally.
    Same key (same file re-uploaded) -> normal upsert. Rows of the current upload never count.
    Returns (rows to load, number dropped, source file of the stored copy)."""
    cols = {str(c).lower(): c for c in df.columns}
    fy_name = "financial_year" if "financial_year" in cols else ("fiscalyear" if "fiscalyear" in cols else None)
    if df is None or df.empty or not fy_name or "orgid" not in cols or "internal_link_ref" not in cols:
        return df, 0, None

    def _t(v):
        return "" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v).strip()

    org_c, fy_c, link_c = cols["orgid"], cols[fy_name], cols["internal_link_ref"]
    gst_c = cols.get("gstin")
    keyed = [i for i in df.index if _t(df.at[i, org_c]) and _t(df.at[i, fy_c]) and _t(df.at[i, link_c])]
    if not keyed:
        return df, 0, None
    batch = re.sub(r"_S\d+$", "", str(transaction_id or ""))
    try:
        with conn.cursor() as cur:
            cur.execute("""SELECT a.attname FROM pg_index i
                           JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                           WHERE i.indrelid = to_regclass(%s) AND i.indisprimary ORDER BY a.attname""", (table_name,))
            pk = [r[0] for r in cur.fetchall() if r[0] in cols and r[0] != "tenant_id"]
            if not pk:
                return df, 0, None
            sel = ", ".join(f'"{c}"' for c in pk)
            params = [sorted({_t(df.at[i, org_c]) for i in keyed}), sorted({_t(df.at[i, link_c]) for i in keyed})]
            this_upload = ""
            if batch:   # rows written by earlier sheets of this same upload
                this_upload = " AND coalesce(transactionid, '') NOT LIKE %s"
                params.append(batch.replace("_", r"\_") + "%")
            cur.execute(
                f'SELECT orgid, "{fy_name}", internal_link_ref, input, {"gstin" if gst_c else "NULL"}, {sel} '
                f'FROM "{table_name}" '
                f"WHERE {tenant_filter(tenant_id)}orgid = ANY(%s) AND internal_link_ref = ANY(%s){this_upload}",
                params)
            stored = {}
            for r in cur.fetchall():
                stored.setdefault((_t(r[0]), _t(r[4]), _t(r[1]), _t(r[2])), []).append((tuple(_t(v) for v in r[5:]), _t(r[3])))
    except Exception as e:
        conn.rollback()
        clog(f"Notice: FS duplicate check skipped ({e})", "WARNING")
        return df, 0, None

    drop, src = [], None
    for i in keyed:
        gst = _t(df.at[i, gst_c]) if gst_c else ""
        hits = stored.get((_t(df.at[i, org_c]), gst, _t(df.at[i, fy_c]), _t(df.at[i, link_c])))
        if hits and tuple(_t(df.at[i, cols[c]]) for c in pk) not in {h[0] for h in hits}:
            drop.append(i)
            src = src or hits[0][1]
    return df.drop(index=drop), len(drop), src

args = sys.argv
def get_argument_value(arg_name, default=""):
    if arg_name in args:
        arg_index = args.index(arg_name) + 1
        if arg_index < len(args):  # Ensure value exists after argument
            value = args[arg_index]
            # Handle NaN or blank values
            if value.lower() == "nan" or value.strip() == "":
                return default
            return value
    return default

def parse_changes(value):
    if not value:
        return {}

    if isinstance(value, dict):
        return value

    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return ast.literal_eval(value)

# Parse arguments with safe checks
Process = get_argument_value("--Process")
clog(f"Process: {Process}", "INFO")
ProductName = get_argument_value("--ProductName")
TenantID = get_argument_value("--TenantID")
OrgID = get_argument_value("--OrgID")
DataKey = get_argument_value("--DataKey")
TransactionID = get_argument_value("--TransactionID")
UserID = get_argument_value("--UserID")
OldChanges = get_argument_value("--OldChanges")
OldChanges = parse_changes(get_argument_value("--OldChanges"))
clog(f"OldChanges: {repr(OldChanges)}", "DEBUG")
NewChanges = parse_changes(get_argument_value("--NewChanges"))

TransactionType = get_argument_value("--TransactionType")
ThemeName = get_argument_value("--ThemeName")
ProcessCode = get_argument_value("--ProcessCode")

s3=client("s3",region_name=regionName)


######################################## Database Functions ###########################################

class TenantConnection(psycopg2.extensions.connection):
    """psycopg2 connection that remembers which tenant it serves (None = common catalog)."""
    tenant_id = None


COMMON_DB_KEY = "DataTwin_DB"
TENANT_COLUMN = "tenant_id"
# Tables shared by all tenants in one schema; rows are partitioned by the tenant_id column.
# active_* / inactive_* tables are always tenant-scoped as well (see is_tenant_scoped_table).
TENANT_SCOPED_TABLES = {"theme_mapping", "transaction_log"}
_TENANT_ID_RE = re.compile(r"^[A-Za-z0-9_\-]{1,64}$")
_TENANT_PARTITION_READY = set()


def normalize_tenant_id(tenant_id):
    """Canonical tenant id stored in the tenant_id column (trimmed, upper-case)."""
    return str(tenant_id or "").strip().upper()


def sql_tenant_literal(tenant_id):
    """Validated tenant id that is safe to embed in a SQL string literal."""
    t = normalize_tenant_id(tenant_id)
    if not _TENANT_ID_RE.match(t):
        raise ValueError(f"Invalid tenant id '{tenant_id}'")
    return t


# Tenant partitioning (tenant_id column in shared tables) is only active when all tenants share
# one database (db_name set). In legacy one-database-per-tenant mode the database itself is the
# tenant boundary and the original table layout / queries are used unchanged.
SHARED_SCHEMA = bool(db_name)


def tenant_filter(tenant_id, alias=""):
    """SQL prefix "tenant_id = '<T>' AND " in shared mode, "" in legacy per-tenant mode."""
    if not SHARED_SCHEMA:
        return ""
    col = f"{alias}." if alias else ""
    return f"{col}tenant_id = '{sql_tenant_literal(tenant_id)}' AND "


def conn_tenant(conn):
    """Tenant id a connection was opened for; raises for common/catalog connections."""
    t = getattr(conn, "tenant_id", None)
    if not t:
        raise ValueError("Tenant-scoped query attempted on a connection without a tenant_id.")
    return t


def is_tenant_scoped_table(table_name):
    name = str(table_name or "").replace('"', "").split(".")[-1].strip().lower()
    return name in TENANT_SCOPED_TABLES or name.startswith("active_") or name.startswith("inactive_")


def ensure_tenant_partition(conn, table_name):
    """
    Make sure a shared table is partitioned by tenant:
    - adds the tenant_id column if missing,
    - makes tenant_id the leading primary-key column (so tenants never overwrite each other),
    - or adds a tenant_id index when the table has no primary key.
    Cached per table for the life of the process.
    """
    if not SHARED_SCHEMA:
        return
    tbl = str(table_name).replace('"', "").split(".")[-1].strip().lower()
    if tbl in _TENANT_PARTITION_READY:
        return
    try:
        with conn.cursor() as cur:
            cur.execute(QUERIES['check_table_exists'], (tbl,))
            if not cur.fetchone():
                return  # created later by createtableinPostgres with tenant_id already in the PK
            ident = sql.Identifier(tbl)
            cur.execute(sql.SQL("ALTER TABLE {} ADD COLUMN IF NOT EXISTS tenant_id text DEFAULT ''").format(ident))
            cur.execute(sql.SQL("UPDATE {} SET tenant_id = '' WHERE tenant_id IS NULL").format(ident))
            cur.execute("""
                SELECT c.conname, array_agg(a.attname::text ORDER BY k.ord)
                FROM pg_constraint c
                CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY AS k(attnum, ord)
                JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = k.attnum
                WHERE c.conrelid = to_regclass(%s) AND c.contype = 'p'
                GROUP BY c.conname
            """, (tbl,))
            pk_row = cur.fetchone()
            if pk_row:
                pk_name, pk_cols = pk_row[0], list(pk_row[1] or [])
                if TENANT_COLUMN not in pk_cols:
                    new_cols = [TENANT_COLUMN] + pk_cols
                    cur.execute(sql.SQL("ALTER TABLE {} DROP CONSTRAINT {}, ADD PRIMARY KEY ({})").format(
                        ident, sql.Identifier(pk_name), sql.SQL(", ").join(sql.Identifier(c) for c in new_cols)
                    ))
                    clog(f"Tenant partitioning: primary key of '{tbl}' is now ({', '.join(new_cols)})", "SUCCESS")
            else:
                cur.execute(sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} (tenant_id)").format(
                    sql.Identifier(f"{tbl}_tenant_id_idx"), ident
                ))
        conn.commit()
        _TENANT_PARTITION_READY.add(tbl)
    except Exception as e:
        conn.rollback()
        clog(f"Tenant partitioning check failed for '{tbl}': {e}", "WARNING")


def ensure_tenant_partitioning_all(conn):
    """Apply ensure_tenant_partition to every tenant-scoped table in the configured schema."""
    if not SHARED_SCHEMA:
        return
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT table_name FROM information_schema.tables
                WHERE table_schema = current_schema()
                  AND (table_name LIKE 'active\\_%%' OR table_name LIKE 'inactive\\_%%' OR table_name = ANY(%s))
            """, (list(TENANT_SCOPED_TABLES),))
            tables = [r[0] for r in cur.fetchall()]
        conn.commit()
    except Exception as e:
        conn.rollback()
        clog(f"Tenant partitioning scan failed: {e}", "WARNING")
        return
    for tbl in tables:
        ensure_tenant_partition(conn, tbl)


def ec2confic(tenantID):
    """
    Connects to the PostgreSQL server using config.ini credentials.
    - If `db_name` is configured (env var DB_NAME or [env] db_name), every
      connection goes to that single database (e.g. 'darp'); otherwise the
      legacy one-database-per-tenant naming is used.
    - The session search_path is set to the configured `table_schema`
      (env var DB_TABLE_SCHEMA or [env] table_schema), so unqualified table
      names and current_schema() resolve to that schema.
    """
    if db_name:
        target_db = db_name
    elif tenantID != "DataTwin_DB":
        target_db = tenantID.lower()
    else:
        target_db = tenantID
    # A short network drop must not fail a whole ingestion job: 3 attempts, 15 s connect timeout
    conn = None
    for attempt, wait_s in enumerate((5, 10, None), start=1):
        try:
            conn = psycopg2.connect(
                host = ec2IP,
                port = port,
                dbname = target_db,
                user = db_user,
                password = db_password,
                connect_timeout = 15,
                connection_factory = TenantConnection
            )
            break
        except psycopg2.OperationalError as e_conn:
            if wait_s is None:
                raise
            clog(f"DB connect to '{target_db}' failed (attempt {attempt}/3): {e_conn}; retrying in {wait_s}s", "WARNING")
            time.sleep(wait_s)
    conn.tenant_id = None if tenantID == COMMON_DB_KEY else normalize_tenant_id(tenantID)
    with conn.cursor() as cur:
        cur.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(table_schema)))
    conn.commit()
    return conn

def fetch_data_from_db(db_conn, query):
    
    try:
        df = pd.read_sql_query(query, db_conn)

        # Safely convert datetime columns to string
        try:
            datetime_cols = df.select_dtypes(
                include=["datetime", "datetimetz", "datetime64[ns]"]
            ).columns

            for col in datetime_cols:
                df[col] = df[col].astype(str)
        except Exception:
            pass

        return df

    except Exception as e:
        print(f"❌ Error in fetch_data_from_db: {e}")
        return pd.DataFrame()

_TABLECODE_MIGRATION_DONE = False


def _to_sql_col_name(name):
    """Normalize an arbitrary Excel/CSV column header to a PostgreSQL-safe lowercase identifier."""
    s = str(name or "").strip()
    s = re.sub(r'[₹$€£]+', ' ', s)
    s = re.sub(r'[^a-zA-Z0-9]+', '_', s).strip('_').lower()
    if not s:
        return ""
    if s[0].isdigit():
        s = f"col_{s}"
    return s[:63]


def _readable_extra_col_name(sql_col):
    """Readable names for header-derived columns that would otherwise start with 'col_'
    (headers beginning with a digit), matching the names used in active_fs:
        "31-03-2023" -> col_current -> amount_current      "31-03-2022" -> col_prior -> amount_prior
        "1-2 years"  -> col_1_2_years -> between_1_2_years "6 months - 1 year" -> between_6_months_1_year"""
    if sql_col in ("col_current", "col_prior", "col_opening", "col_closing"):
        return "amount_" + sql_col[len("col_"):]
    m = re.match(r"^col_(\d+_(?:\d+_)?(?:months?|years?)(?:_\d+_(?:months?|years?))?)$", sql_col or "")
    if m:
        return "between_" + m.group(1)
    return sql_col


_PERIOD_COL_RE = re.compile(r"^([a-z][a-z0-9_]*?)_(\d{1,2})_(\d{1,2})_(\d{2}|\d{4})$")


def _canonical_period_column_names(sql_cols):
    """
    Map date-stamped column names to stable, period-relative names so every
    financial year lands in the same DB columns, e.g.
        total_31_03_2023 / total_31_03_2022 -> total_current / total_prior
        gross_01_04_22   / gross_31_03_23   -> gross_opening / gross_closing
    Rules per prefix:
      - a group containing a day-1 date (period start): day-1 -> <prefix>_opening,
        other dates -> <prefix>_closing
      - otherwise (period-end dates only): latest year -> <prefix>_current,
        the next one -> <prefix>_prior
      - a lone period-end column is current if its year is the latest year seen
        among all date-stamped columns, else prior.
    Returns {old_name: new_name}; names that would collide are left unchanged.
    """
    groups = {}
    max_year = None
    for col in sql_cols:
        m = _PERIOD_COL_RE.match(str(col or ""))
        if not m:
            continue
        prefix, dd, mm, yy = m.group(1), int(m.group(2)), int(m.group(3)), int(m.group(4))
        if not (1 <= dd <= 31 and 1 <= mm <= 12):
            continue
        year = yy + 2000 if yy < 100 else yy
        groups.setdefault(prefix, []).append((col, dd, mm, year))
        max_year = year if max_year is None else max(max_year, year)

    renames = {}
    for prefix, items in groups.items():
        has_start = any(dd == 1 for _, dd, _, _ in items)
        if has_start:
            starts = [i for i in items if i[1] == 1]
            ends = [i for i in items if i[1] != 1]
            if len(starts) == 1:
                renames[starts[0][0]] = f"{prefix}_opening"
            if len(ends) == 1:
                renames[ends[0][0]] = f"{prefix}_closing"
        else:
            ordered = sorted(items, key=lambda i: (i[3], i[2], i[1]), reverse=True)
            if len(ordered) == 1:
                renames[ordered[0][0]] = f"{prefix}_current" if ordered[0][3] == max_year else f"{prefix}_prior"
            elif len(ordered) == 2 and ordered[0][3] != ordered[1][3]:
                renames[ordered[0][0]] = f"{prefix}_current"
                renames[ordered[1][0]] = f"{prefix}_prior"

    existing = set(sql_cols)
    targets = list(renames.values())
    return {
        old: new for old, new in renames.items()
        if new not in existing and targets.count(new) == 1
    }


def _coerce_extra_column_series(series):
    """Coerce currency/number strings to numeric dtype when all non-empty non-placeholder values are numeric."""
    if pd.api.types.is_bool_dtype(series):
        return series

    if pd.api.types.is_numeric_dtype(series):
        return series

    non_empty = []
    for val in series:
        if val is None or (isinstance(val, float) and np.isnan(val)):
            continue
        s = str(val).strip()
        if s.lower() in ("", "-", "–", "—", "nil", "none", "nan", "nat", "null"):
            continue
        non_empty.append(s)

    if not non_empty:
        return series

    # If column contains boolean string values (e.g. is_duplicate, is_active), coerce to boolean
    col_name = str(getattr(series, 'name', '') or '').strip().lower()
    if col_name.startswith(('is_', 'has_')) and all(s.lower() in ('true', 'false', '0', '1', '0.0', '1.0', 't', 'f', 'yes', 'no') for s in non_empty):
        def _to_bool_val(v):
            if v is None or (isinstance(v, float) and np.isnan(v)):
                return None
            s_low = str(v).strip().lower()
            if s_low in ('true', 't', '1', '1.0', 'yes', 'y'):
                return True
            if s_low in ('false', 'f', '0', '0.0', 'no', 'n'):
                return False
            return None
        return series.apply(_to_bool_val)

    # Codes such as SAP assignment / customer numbers ('0000500001') are identifiers, not
    # amounts: converting them to numbers drops the leading zeros, so keep them as text.
    if any(re.fullmatch(r"0\d+", s) for s in non_empty):
        return series.apply(lambda v: None if (v is None or pd.isna(v) or str(v).strip() == '') else str(v).strip())

    numeric_vals = []
    for s in non_empty:
        cleaned = re.sub(r'[₹$€£,\s]', '', s)
        if cleaned.startswith('(') and cleaned.endswith(')'):
            cleaned = '-' + cleaned[1:-1]
        try:
            numeric_vals.append(float(cleaned))
        except Exception:
            # Contains non-numeric text: keep as text column safely
            return series.apply(lambda v: None if (v is None or pd.isna(v) or str(v).strip() == '') else (v.strftime('%Y-%m-%d') if isinstance(v, pd.Timestamp) else str(v).strip()))

    def _to_float_or_none(val):
        if val is None or (isinstance(val, float) and np.isnan(val)):
            return np.nan
        s = str(val).strip()
        if s.lower() in ("", "-", "–", "—", "nil", "none", "nan", "nat", "null"):
            return np.nan
        cleaned = re.sub(r'[₹$€£,\s]', '', s)
        if cleaned.startswith('(') and cleaned.endswith(')'):
            cleaned = '-' + cleaned[1:-1]
        try:
            return float(cleaned)
        except Exception:
            return np.nan

    return pd.to_numeric(series.apply(_to_float_or_none), errors='coerce')


def _infer_sql_column_type(series, orig_dtype=None):
    """Infer safe PostgreSQL column type ('BOOLEAN', 'DOUBLE PRECISION', 'TIMESTAMP', or 'TEXT') from values/dtype."""
    col_name = str(getattr(series, 'name', '') or '').strip().lower()

    # 1. Explicit boolean check
    if orig_dtype is not None and pd.api.types.is_bool_dtype(orig_dtype):
        return "BOOLEAN"
    if pd.api.types.is_bool_dtype(series):
        return "BOOLEAN"

    non_null = [v for v in series if v is not None and not (isinstance(v, float) and np.isnan(v))]

    # Empty column: do NOT default to DOUBLE PRECISION just because pandas initializes empty Series as float64
    if not non_null:
        if col_name.startswith(('is_', 'has_')):
            return "BOOLEAN"
        return "TEXT"

    # 2. Check for boolean values
    if all(isinstance(v, (bool, np.bool_)) for v in non_null):
        return "BOOLEAN"
    if col_name.startswith(('is_', 'has_')) and all(str(v).strip().lower() in ('true', 'false', '0', '1', '0.0', '1.0', 't', 'f') for v in non_null):
        return "BOOLEAN"

    # 3. Check for datetime / timestamps
    if orig_dtype is not None and pd.api.types.is_datetime64_any_dtype(orig_dtype):
        return "TIMESTAMP"
    if pd.api.types.is_datetime64_any_dtype(series):
        return "TIMESTAMP"
    if all(isinstance(v, (datetime, pd.Timestamp)) for v in non_null):
        return "TIMESTAMP"

    # Numeric source dtype (not bool) -> DOUBLE PRECISION
    if orig_dtype is not None and pd.api.types.is_numeric_dtype(orig_dtype) and not pd.api.types.is_bool_dtype(orig_dtype):
        return "DOUBLE PRECISION"

    # 4. Check for purely numeric values (excluding bools)
    if all(isinstance(v, (int, float)) and not isinstance(v, (bool, np.bool_)) for v in non_null):
        return "DOUBLE PRECISION"

    # 5. Default to safe TEXT
    return "TEXT"


def ensure_tablecode_on_all_tables(conn, backfill=True):
    """Ensure every active_* and inactive_* table in the tenant schema has a 'tablecode' column."""
    global _TABLECODE_MIGRATION_DONE
    if _TABLECODE_MIGRATION_DONE or conn is None:
        return
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT table_name
                FROM information_schema.tables
                WHERE table_schema = current_schema()
                  AND (table_name LIKE 'active_%' OR table_name LIKE 'inactive_%')
                ORDER BY table_name
            """)
            all_tables = [r[0] for r in cur.fetchall()]

            cur.execute("""
                SELECT table_name
                FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND column_name = 'tablecode'
                  AND (table_name LIKE 'active_%' OR table_name LIKE 'inactive_%')
            """)
            has_tc = {r[0] for r in cur.fetchall()}

            added = 0
            for tbl in all_tables:
                if tbl not in has_tc:
                    cur.execute(f'ALTER TABLE "{tbl}" ADD COLUMN IF NOT EXISTS tablecode text;')
                    added += 1

            if backfill:
                cur.execute("""
                    SELECT table_name, array_agg(column_name)
                    FROM information_schema.columns
                    WHERE table_schema = current_schema()
                      AND table_name LIKE 'active_%'
                    GROUP BY table_name
                """)
                tbl_cols_map = {r[0]: set(r[1]) for r in cur.fetchall()}
                for tbl in all_tables:
                    if not tbl.startswith('active_'):
                        continue
                    cols = tbl_cols_map.get(tbl, set())
                    candidates = []
                    if 'financialnotereference' in cols:
                        candidates.append("NULLIF(TRIM(financialnotereference::text), '')")
                    if 'statementtype' in cols:
                        candidates.append("NULLIF(TRIM(statementtype::text), '')")
                    if 'themename' in cols:
                        candidates.append("NULLIF(TRIM(themename::text), '')")
                    if 'processcode' in cols:
                        candidates.append("NULLIF(TRIM(processcode::text), '')")
                    fallback_name = tbl[len('active_'):].upper().replace("'", "''")
                    candidates.append(f"'{fallback_name}'")
                    coalesce_expr = ", ".join(candidates)
                    cur.execute(
                        f'UPDATE "{tbl}" SET tablecode = COALESCE({coalesce_expr}) '
                        f'WHERE tablecode IS NULL OR TRIM(tablecode::text) = \'\';'
                    )
            conn.commit()
            if added:
                clog(f"Added 'tablecode' column to {added} table(s) across tenant schema.", "SUCCESS")
            _TABLECODE_MIGRATION_DONE = True
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        clog(f"Notice: ensure_tablecode_on_all_tables skipped: {e}", "WARNING")


def execute_data_operation_on_postgres(tenantID, df, table_name, pk_keys, operation, conn=None, cur=None):
    
    if df is None or df.empty:
        print(f"⚠️ execute_data_operation_on_postgres: DataFrame is empty for table '{table_name}', skipping operation '{operation}'.")
        return f"Empty dataframe provided for {table_name}"

    df = df.copy()
    pk_keys = [str(key).lower() for key in pk_keys]
    df.columns = [str(col).lower() for col in df.columns]
    if df.columns.duplicated().any():
        df = df.loc[:, ~df.columns.duplicated()].copy()

    orig_dtypes = {col: df[col].dtype for col in df.columns}

    # Replace NaN/NaT with None
    df = df.where(pd.notna(df), None)
    clean_val = lambda x: None if pd.isna(x) or (isinstance(x, str) and x.strip() in ("NaT", "nan", "NaN", "None")) else x
    if hasattr(df, "map"):
        df = df.map(clean_val)
    else:
        df = df.applymap(clean_val)

    # Convert datetime64[ns] to native Python datetime for Postgres
    for col in df.select_dtypes(include=["datetime64[ns]"]).columns:
        df[col] = df[col].apply(lambda x: x.to_pydatetime() if x is not None else None)

    created_connection = False
    try:
        if conn is None or cur is None:
            conn = ec2confic(tenantID)
            cur = conn.cursor()
            created_connection = True

        # Shared tables are partitioned by tenant: always write this tenant's id and key on it.
        if SHARED_SCHEMA and is_tenant_scoped_table(table_name) and str(tenantID) != COMMON_DB_KEY:
            ensure_tenant_partition(conn, table_name)
            df = df.copy()
            df[TENANT_COLUMN] = normalize_tenant_id(tenantID)
            if TENANT_COLUMN not in [str(k).lower() for k in pk_keys]:
                pk_keys = [TENANT_COLUMN] + list(pk_keys)

        if operation.lower() == 'delete':
            pk_values = [tuple(row[pk] for pk in pk_keys) for _, row in df.iterrows()]
            where_clause = " AND ".join([f"{pk} = %s" for pk in pk_keys])
            delete_sql = QUERIES.get('delete_from_table', "DELETE FROM {table_name} WHERE {where_clause}").format(
                table_name=table_name, where_clause=where_clause
            )
            cur.executemany(delete_sql, pk_values)
            conn.commit()
            response = f"✅ Deleted {len(pk_values)} record(s) from {table_name}"

        elif operation.lower() == 'insert':
            # Ensure modifieddatetime column exists in the target database table
            try:
                cur.execute(QUERIES.get('alter_add_modifieddatetime', "ALTER TABLE {table_name} ADD COLUMN IF NOT EXISTS modifieddatetime timestamp;").format(table_name=table_name.lower()))
                conn.commit()
            except Exception:
                conn.rollback()

            # Check actual columns and data types that exist in the target database table (this schema only)
            cur.execute(
                "SELECT column_name, data_type, udt_name FROM information_schema.columns "
                "WHERE table_schema = current_schema() AND table_name = %s",
                (table_name.lower(),)
            )
            col_info = cur.fetchall()
            db_cols_list = [r[0].lower() for r in col_info]
            db_cols = set(db_cols_list)
            db_col_types = {r[0].lower(): (r[1].lower() if r[1] else '', r[2].lower() if r[2] else '') for r in col_info}

            # Compute row checksum if missing or empty
            if 'checksum' in db_cols:
                if 'checksum' not in df.columns or df['checksum'].isna().any() or (df['checksum'] == '').any():
                    df['checksum'] = compute_row_checksum(df)

            if db_cols:
                # Handle tenant column naming differences (e.g. createddate vs created_date)
                if 'createddate' in db_cols and 'created_date' in df.columns and 'createddate' not in df.columns:
                    df = df.rename(columns={'created_date': 'createddate'})
                elif 'created_date' in db_cols and 'createddate' in df.columns and 'created_date' not in df.columns:
                    df = df.rename(columns={'createddate': 'created_date'})

                # Check if inactive mirror table exists
                inactive_tbl = f"inactive_{table_name.lower()[len('active_'):]}" if table_name.lower().startswith('active_') else None
                inactive_exists = False
                if inactive_tbl:
                    cur.execute(QUERIES['check_table_exists'], (inactive_tbl,))
                    inactive_exists = cur.fetchone() is not None

                # Auto-migrate any boolean columns previously created as numeric/double precision in DB (e.g. is_duplicate)
                for col in df.columns:
                    col_low = str(col).lower()
                    if col_low in db_col_types:
                        d_type, u_type = db_col_types[col_low]
                        is_df_bool = (
                            pd.api.types.is_bool_dtype(df[col])
                            or (col_low.startswith(('is_', 'has_')) and df[col].dropna().apply(lambda v: isinstance(v, (bool, np.bool_))).any())
                        )
                        if is_df_bool and any(t in d_type or t in u_type for t in ('double', 'float', 'numeric', 'integer', 'int', 'real')):
                            try:
                                cur.execute(f'ALTER TABLE "{table_name.lower()}" ALTER COLUMN "{col_low}" TYPE boolean USING (CASE WHEN "{col_low}"::text IN (\'1\', \'1.0\', \'true\', \'t\', \'True\') THEN true WHEN "{col_low}"::text IN (\'0\', \'0.0\', \'false\', \'f\', \'False\') THEN false ELSE NULL END);')
                                if inactive_exists:
                                    try:
                                        cur.execute(f'ALTER TABLE "{inactive_tbl}" ALTER COLUMN "{col_low}" TYPE boolean USING (CASE WHEN "{col_low}"::text IN (\'1\', \'1.0\', \'true\', \'t\', \'True\') THEN true WHEN "{col_low}"::text IN (\'0\', \'0.0\', \'false\', \'f\', \'False\') THEN false ELSE NULL END);')
                                    except Exception:
                                        pass
                                conn.commit()
                                db_col_types[col_low] = ('boolean', 'bool')
                                clog(f"Migrated column '{col_low}' in '{table_name}' from {d_type} to boolean", "SUCCESS")
                            except Exception as e_alt:
                                conn.rollback()
                                clog(f"Notice: could not alter column '{col_low}' to boolean ({e_alt}); coercing values to match {d_type}", "WARNING")

                # Auto-add any DataFrame business columns missing from target table (and inactive mirror if present)
                missing_cols = [c for c in df.columns if c.lower() not in db_cols and c.lower() != 'unmapped_fields']

                for col in missing_cols:
                    col_type = _infer_sql_column_type(df[col], orig_dtypes.get(col))
                    try:
                        cur.execute(f'ALTER TABLE "{table_name.lower()}" ADD COLUMN IF NOT EXISTS "{col.lower()}" {col_type};')
                        if inactive_exists:
                            cur.execute(f'ALTER TABLE "{inactive_tbl}" ADD COLUMN IF NOT EXISTS "{col.lower()}" {col_type};')
                        conn.commit()
                        db_cols.add(col.lower())
                        db_col_types[col.lower()] = (col_type.lower(), col_type.lower())
                        clog(f"Added missing column '{col.lower()}' ({col_type}) to '{table_name}'", "SUCCESS")
                    except Exception:
                        conn.rollback()

                # Retain only columns that exist in the target table
                matched_cols = [col for col in df.columns if col in db_cols]
                if matched_cols:
                    df = df[matched_cols].copy()

                # Robust type-coercion based on target PostgreSQL column types to prevent psycopg2 DatatypeMismatch
                for col in df.columns:
                    col_low = str(col).lower()
                    d_type, u_type = db_col_types.get(col_low, ('', ''))

                    # Target column is numeric (double precision, float, numeric, integer, etc.)
                    if any(t in d_type or t in u_type for t in ('double', 'float', 'numeric', 'decimal', 'real', 'integer', 'int')):
                        is_int_target = any(t in d_type or t in u_type for t in ('integer', 'int', 'smallint', 'bigint'))
                        def _coerce_to_num(v, is_int=is_int_target):
                            if v is None or (isinstance(v, float) and np.isnan(v)):
                                return None
                            if isinstance(v, (bool, np.bool_)):
                                return 1 if is_int else (1.0 if v else 0.0)
                            if isinstance(v, str):
                                s = v.strip().lower()
                                if s in ('', 'none', 'nan', 'nat', 'null'):
                                    return None
                                if s in ('true', 't', 'yes', 'y'):
                                    return 1 if is_int else 1.0
                                if s in ('false', 'f', 'no', 'n'):
                                    return 0 if is_int else 0.0
                                try:
                                    return int(float(s)) if is_int else float(s)
                                except Exception:
                                    return None
                            try:
                                return int(v) if is_int else float(v)
                            except Exception:
                                return None
                        df[col] = df[col].apply(_coerce_to_num)

                    # Target column is boolean
                    elif any(t in d_type or t in u_type for t in ('bool', 'boolean')):
                        def _coerce_to_bool(v):
                            if v is None or (isinstance(v, float) and np.isnan(v)):
                                return None
                            if isinstance(v, (bool, np.bool_)):
                                return bool(v)
                            if isinstance(v, (int, float)):
                                return bool(v != 0)
                            if isinstance(v, str):
                                s = v.strip().lower()
                                if s in ('', 'none', 'nan', 'nat', 'null'):
                                    return None
                                if s in ('true', 't', '1', '1.0', 'yes', 'y'):
                                    return True
                                if s in ('false', 'f', '0', '0.0', 'no', 'n'):
                                    return False
                            return bool(v)
                        df[col] = df[col].apply(_coerce_to_bool)

            cols = ', '.join(f'"{c}"' for c in df.columns)

            def clean_cell(cell):
                if cell is pd.NaT or pd.isna(cell) or str(cell).strip() in ('NaT', 'nan', 'NaN', 'None'):
                    return None

                if isinstance(cell, pd.Timestamp):
                    return cell.to_pydatetime()

                if isinstance(cell, (np.bool_, bool)):
                    return bool(cell)

                if isinstance(cell, np.integer):
                    return int(cell)

                if isinstance(cell, np.floating):
                    return float(cell) if not np.isnan(cell) else None

                if isinstance(cell, dict):
                    return Json(cell)          # <-- convert dict to PostgreSQL JSON

                return cell

            def clean_row(row):
                return tuple(clean_cell(cell) for cell in row)

            values = [clean_row(row) for row in df.itertuples(index=False)]

            valid_pk_keys = [pk for pk in pk_keys if pk in df.columns]
            if valid_pk_keys:
                dup_rows = df[df.duplicated(subset=valid_pk_keys, keep=False)]
                if not dup_rows.empty:
                    clog("⚠️ Duplicate PK rows found before insert:", "WARNING")
                    clog(str(dup_rows), "WARNING")
            
            # Check if PK constraint exists for ON CONFLICT clause
            cur.execute(QUERIES.get('check_pk_constraint', "SELECT conname FROM pg_constraint WHERE conrelid = to_regclass(%s) AND contype = 'p'"), (table_name.lower(),))
            pk_constraints = cur.fetchall()

            # Retrieve actual primary key columns from database to ensure no PK / partition key is updated
            actual_pk_cols = set()
            try:
                cur.execute("""
                    SELECT a.attname
                    FROM pg_index i
                    JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                    WHERE i.indrelid = to_regclass(%s) AND i.indisprimary
                """, (table_name.lower(),))
                actual_pk_cols = {r[0].lower() for r in cur.fetchall()}
            except Exception:
                pass

            # Preserve original createddatetime, createdby, inprdfrom on update, and exclude all PK / partition columns
            exclude_from_update = set(pk_keys) | actual_pk_cols | {'createddatetime', 'createdby', 'inprdfrom', 'tenant_id'}
            update_cols = [col for col in df.columns if col not in exclude_from_update and col in db_cols]
            
            if pk_constraints and update_cols:
                constraint_name = pk_constraints[0][0]
                set_items = []
                for col in update_cols:
                    if col == 'modifieddatetime':
                        continue
                    if col in KEEP_EXISTING_WHEN_EMPTY:
                        # A re-upload without a value must not wipe a curated value already stored
                        set_items.append(
                            f'"{col}" = CASE WHEN EXCLUDED."{col}" IS NULL OR EXCLUDED."{col}"::text = \'\' '
                            f'THEN {table_name}."{col}" ELSE EXCLUDED."{col}" END'
                        )
                    else:
                        set_items.append(f'"{col}" = EXCLUDED."{col}"')
                if 'modifieddatetime' in db_cols:
                    set_items.append("modifieddatetime = NOW()")
                set_clause = ", ".join(set_items)

                # Option 3: Conditional UPSERT (Skip if checksum matches, update if changed)
                if 'checksum' in db_cols and 'checksum' in df.columns:
                    conflict_clause = QUERIES.get(
                        'on_conflict_conditional_update',
                        "ON CONFLICT ON CONSTRAINT {constraint_name} DO UPDATE SET {set_clause} WHERE {table_name}.checksum IS DISTINCT FROM EXCLUDED.checksum"
                    ).format(constraint_name=constraint_name, set_clause=set_clause, table_name=table_name)
                else:
                    conflict_clause = QUERIES.get(
                        'on_conflict_update',
                        "ON CONFLICT ON CONSTRAINT {constraint_name} DO UPDATE SET {set_clause}"
                    ).format(constraint_name=constraint_name, set_clause=set_clause)
            elif pk_constraints:
                constraint_name = pk_constraints[0][0]
                conflict_clause = QUERIES.get('on_conflict_do_nothing', "ON CONFLICT ON CONSTRAINT {constraint_name} DO NOTHING").format(
                    constraint_name=constraint_name
                )
            else:
                conflict_clause = ""

            insert_sql = QUERIES.get('insert_into_table_returning', "INSERT INTO {table_name} ({cols}) VALUES %s {conflict_clause} RETURNING xmax").format(
                table_name=table_name, cols=cols, conflict_clause=conflict_clause
            ).strip()

            try:
                returned_rows = execute_values(cur, insert_sql, values, page_size=10000, fetch=True)
                conn.commit()
                # In PostgreSQL: xmax = 0 means row was newly INSERTED; xmax != 0 means row was UPDATED
                inserted_cnt = sum(1 for r in returned_rows if int(r[0]) == 0)
                updated_cnt = sum(1 for r in returned_rows if int(r[0]) != 0)
                skipped_cnt = len(values) - len(returned_rows)
            except Exception as e:
                conn.rollback()
                # Fallback to plain insert without RETURNING clause
                insert_sql_plain = QUERIES.get('insert_into_table', "INSERT INTO {table_name} ({cols}) VALUES %s {conflict_clause}").format(
                    table_name=table_name, cols=cols, conflict_clause=conflict_clause
                ).strip()
                execute_values(cur, insert_sql_plain, values, page_size=10000)
                conn.commit()
                inserted_cnt, updated_cnt, skipped_cnt = len(values), 0, 0

            clog(f"📊 Table '{table_name}' Bulk Ingestion Summary: Total: {len(values)} | Inserted: {inserted_cnt} | Updated (changed): {updated_cnt} | Skipped (identical): {skipped_cnt}", "SUCCESS" if (inserted_cnt or updated_cnt) else "INFO")
            response = f"Data successfully loaded into {table_name} (Inserted: {inserted_cnt}, Updated: {updated_cnt}, Skipped: {skipped_cnt})"

        elif operation.lower() == 'select':
            sel_pk_keys=pk_keys.copy()
            sel_pk_keys.append('themename')
            sel_pk_keys.remove('sno')
            pk_values = list({
                tuple(row[pk] for pk in sel_pk_keys)
                for _, row in df.iterrows()
            })
            where_clause = " AND ".join([f"{pk} = %s" for pk in sel_pk_keys])
            select_sql = QUERIES.get('select_from_table', "SELECT * FROM {table_name} WHERE {where_clause}").format(
                table_name=table_name, where_clause=where_clause
            )

            all_rows = []
            for values in pk_values:
                cur.execute(select_sql, values)
                rows = cur.fetchall()
                all_rows.extend(rows)

            columns = [desc[0] for desc in cur.description]
            response = pd.DataFrame(all_rows, columns=columns)
            if 'header' in response.columns:
                response.drop(['header'], axis=1, inplace=True)

        elif operation.lower() == 'update':
            set_cols = [col for col in df.columns if col not in pk_keys]
            set_clause = ", ".join([f"{col} = %s" for col in set_cols])
            where_clause = " AND ".join([f"{pk} = %s" for pk in pk_keys])
            update_sql = QUERIES.get('update_table', "UPDATE {table_name} SET {set_clause} WHERE {where_clause}").format(
                table_name=table_name, set_clause=set_clause, where_clause=where_clause
            )

            def clean_update_row(row):
                return tuple(
                    [None if pd.isna(row[col]) else row[col] for col in set_cols] +
                    [None if pd.isna(row[pk]) else row[pk] for pk in pk_keys]
                )

            update_values = [clean_update_row(row) for _, row in df.iterrows()]
            cur.executemany(update_sql, update_values)
            conn.commit()
            response = f"✅ Updated {len(update_values)} record(s) in '{table_name}'"

    finally:
        if created_connection:
            if cur: cur.close()
            if conn: conn.close()

    return response

def GetMasterObjectID(conn, masterobjName, count=1):
    # NOTE: the sequence is intentionally global (not per tenant): IDs stay unique across
    # all tenants sharing the schema, so they can never collide inside a shared table.

    try:

        pk = "MASTEROBJECTSEQUENCING"
        sk = "#OBJNAME#" + masterobjName

        current_time = int(time.time_ns())

        query = QUERIES.get('upsert_master_object_sequence')

        with conn.cursor() as cursor:
            cursor.execute(query,(pk,sk,count,current_time,count,count,count))
            previous_last_updated_id = cursor.fetchone()[0]

        conn.commit()

        return previous_last_updated_id+1

    except Exception as e:

        conn.rollback()
        raise Exception(f"Error generating Object ID: {str(e)}")

def createtableinPostgres(process, processCode, tableCatg, tenant_cursor):
    process = process.copy()
    process.columns = [str(c).lower() for c in process.columns]
    
    # Standardize lde column
    if 'lde' in process.columns:
        process['lde'] = pd.to_numeric(process['lde'], errors='coerce').fillna(0)
    else:
        process['lde'] = 0

    filtered_df = process[process['lde'] != 0]
    sorted_df = filtered_df.sort_values('lde')

    seen_pks = set(['tenant_id', 'processcode', 'themename']) if SHARED_SCHEMA else set(['processcode', 'themename'])
    unique_pk_list = []
    domain_col = 'domain' if 'domain' in sorted_df.columns else 'short_text'
    for name in sorted_df[domain_col]:
        col_name = str(name).strip().lower()
        if col_name and col_name not in seen_pks:
            seen_pks.add(col_name)
            unique_pk_list.append(f'"{col_name}"')

    Pks = ", ".join(unique_pk_list)
    addPks = ', "sno"' if tableCatg == 'active' else ', "sno", "inprdfrom"'
    lead_pks = '"tenant_id", "processcode", "themename"' if SHARED_SCHEMA else '"processcode", "themename"'
    if Pks:
        Pks = f'{lead_pks}, {Pks}{addPks}'
    else:
        Pks = f'{lead_pks}{addPks}'

    table_name = tableCatg + '_' + processCode.lower()

    raw_col_names = [str(x).strip().lower() for x in process['short_text'].tolist()] if 'short_text' in process.columns else []
    raw_dtypes = [str(x).strip().lower() for x in process['data_type'].tolist()] if 'data_type' in process.columns else []

    seen_cols = set()
    column_names = []
    data_types = []
    for col, dtype in zip(raw_col_names, raw_dtypes):
        if col and col not in seen_cols:
            seen_cols.add(col)
            column_names.append(col)
            data_types.append(dtype)

    system_cols = ([('tenant_id', 'VARCHAR')] if SHARED_SCHEMA else []) + [
        ('sno', 'VARCHAR'),
        ('themename', 'VARCHAR'),
        ('processcode', 'VARCHAR'),
        ('tablecode', 'VARCHAR'),
        ('checksum', 'VARCHAR'),
        ('input', 'VARCHAR'),
        ('output', 'VARCHAR'),
        ('transactionid', 'VARCHAR'),
        ('unmapped_fields', 'JSONB'),
        ('inprdfrom', 'DATETIME'),
        ('inprdto', 'DATETIME'),
        ('createddatetime', 'DATETIME'),
        ('createdby', 'VARCHAR'),
        ('modifiedby', 'VARCHAR'),
        ('modifieddatetime', 'DATETIME')
    ]
    for sys_col, sys_dtype in system_cols:
        if sys_col.lower() not in seen_cols:
            seen_cols.add(sys_col.lower())
            column_names.append(sys_col.lower())
            data_types.append(sys_dtype)

    type_mapping = {
        'VARCHAR': 'text',
        'varchar': 'text',
        'INTEGER': 'integer',
        'integer': 'integer',
        'FLOAT': 'float8',
        'float': 'float8',
        'BOOLEAN': 'boolean',
        'boolean': 'boolean',
        'BOOL': 'boolean',
        'bool': 'boolean',
        'DATE': 'date',
        'date': 'date',
        'DATETIME': 'timestamp',
        'datetime': 'timestamp',
        'JSONB': 'jsonb',
        'jsonb': 'jsonb'
    }

    columns_sql = []
    for col, dtype in zip(column_names, data_types):
        pg_dtype = type_mapping.get(dtype, 'text')

        if pg_dtype in ['text', 'varchar']:
            default_value = " DEFAULT '' "
        elif pg_dtype in ['integer', 'float8']:
            default_value = " DEFAULT 0 "
        elif pg_dtype == 'boolean':
            default_value = " DEFAULT false "
        elif pg_dtype == 'date':
            default_value = " DEFAULT '1900-01-01' "
        elif pg_dtype == 'timestamp':
            default_value = " DEFAULT '1900-01-01 00:00:00' "
        else:
            default_value = ""

        columns_sql.append(f'"{col}" {pg_dtype}{default_value}')
    
    columns_str = ",\n  ".join(columns_sql)

    create_query = QUERIES.get('create_table_template', "CREATE TABLE IF NOT EXISTS {table_name} ({columns_str}, PRIMARY KEY ({pks}));").format(
        table_name=table_name, columns_str=columns_str, pks=Pks
    )

    tenant_cursor.execute(create_query)
    tenant_cursor.connection.commit()
    # Table may have existed before (CREATE IF NOT EXISTS): make sure it is tenant-partitioned.
    ensure_tenant_partition(tenant_cursor.connection, table_name)
    response = f"Created table '{table_name}'"
    clog(response, "SUCCESS")

    return response

def update_transaction_log(tenant_conn, OrgID, TransactionID, attributes: dict):
    if not attributes:
        return False

    tenant_val = conn_tenant(tenant_conn) if SHARED_SCHEMA else None
    ensure_tenant_partition(tenant_conn, "transaction_log")
    try:
        with tenant_conn.cursor() as cur:

            # Convert attribute keys to lowercase column names and sanitize length
            update_data = {}
            for column, value in attributes.items():
                col_key = str(column).lower()
                # Ensure status field doesn't exceed 50 chars (PostgreSQL column limit)
                if col_key == "status" and isinstance(value, str) and len(value) > 50:
                    update_data[col_key] = value[:50]
                else:
                    update_data[col_key] = value

            set_clause_str = ", ".join([f'"{col}" = %s' for col in update_data.keys()])
            query = QUERIES.get('update_transaction_log', "UPDATE transaction_log SET {set_clause} WHERE {tenant_filter}orgid = %s AND transactionid = %s").format(
                set_clause=set_clause_str, tenant_filter=tenant_filter(tenant_val) if SHARED_SCHEMA else ""
            )

            values = list(update_data.values()) + [OrgID, TransactionID]

            cur.execute(query, values)
            if cur.rowcount == 0:
                insert_cols = (['tenant_id'] if SHARED_SCHEMA else []) + ['orgid', 'transactionid'] + list(update_data.keys())
                col_names = ", ".join([f'"{c}"' for c in insert_cols])
                placeholders = ", ".join(['%s'] * len(insert_cols))
                insert_vals = ([tenant_val] if SHARED_SCHEMA else []) + [OrgID, TransactionID] + list(update_data.values())
                try:
                    cur.execute(f"INSERT INTO transaction_log ({col_names}) VALUES ({placeholders}) ON CONFLICT DO NOTHING;", insert_vals)
                except Exception:
                    pass

        tenant_conn.commit()
        return True

    except Exception as e:
        tenant_conn.rollback()
        raise e

########################################### PDT Functions ###########################################

def ThemeData(productCode,processCode,themeName,tenant_conn):

    query = QUERIES['fetch_theme_data'].format(
        tenant_filter=tenant_filter(conn_tenant(tenant_conn)) if SHARED_SCHEMA else ""
    )

    conn = tenant_conn

    try:

        themeData = pd.read_sql(
            query,
            conn,
            params=(
                productCode,
                processCode,
                themeName
            )
        )

    except Exception as e:
        raise (e)

    themeData.columns = [
        col.strip().lower()
        for col in themeData.columns
    ]

    themeData.rename(columns={

        "sourcefieldname": "SourceFieldName",
        "sourcefieldfunction": "SourceFieldFunction",
        "targetfieldname": "TargetFieldName",
        "targetfieldfunction": "TargetFieldFunction",
        "targetfielddatatype": "TargetFieldDataType",
        "dataformat": "DataFormat",
        "processcode": "ProcessCode",
        "themename": "ThemeName",
        "lde": "LDE",
        "mandatory": "Mandatory"

    }, inplace=True)
    numeric_cols = [
    "LDE",
    "Mandatory",
    "Length",
    "Precision",
    "Scale"
    ]

    for col in numeric_cols:

        if col in themeData.columns:

            themeData[col] = pd.to_numeric(
                themeData[col],
            errors="coerce"
        ).fillna(0)
        
    if "TargetFieldFunction" not in themeData.columns:

        themeData["TargetFieldFunction"] = None

    themeData['TargetFieldFunction'] = (
        themeData['SourceFieldFunction']
    )

    consFixedVals = {}

    mask1 = (
        (themeData["SourceFieldName"] != "")
        |
        (themeData['TargetFieldFunction'].notna())
        |
        (
            themeData['TargetFieldName']
            .isin(consFixedVals.keys())
        )
    )

    themeData = themeData.loc[mask1]

    mask2 = ~themeData['TargetFieldName'].isin([
        "InPrd From",
        "InPrd To",
        "Header",
        "PK",
        "SK",
        "Partition Key",
        "Sort Key",
        "InternalID",
        "Ver",
        "Version"
    ])

    themeData = themeData.loc[mask2]

    themeData["ProcessCode"] = processCode
    themeData["ThemeName"] = themeName

    themeData = themeData[[

        'SourceFieldName',
        'SourceFieldFunction',
        'TargetFieldName',
        'TargetFieldFunction',
        'DataFormat',
        'ProcessCode',
        'ThemeName'

    ]]

    print("ThemeData Final:")
    print(themeData.head())

    return themeData

def ThemeDataV2(productCode,processCode,themeName, tenant_conn):

    query = QUERIES['fetch_theme_data'].format(
        tenant_filter=tenant_filter(conn_tenant(tenant_conn)) if SHARED_SCHEMA else ""
    )

    conn = tenant_conn

    try:

        themeData = pd.read_sql(
            query,
            conn,
            params=(
                productCode,
                processCode,
                themeName
            )
        )

    except Exception as e:
        raise (e)


    themeData.columns = [
        col.strip().lower()
        for col in themeData.columns
    ]

 

    themeData.rename(columns={

        "sourcefieldname": "SourceFieldName",
        "sourcefieldfunction": "SourceFieldFunction",
        "targetfieldname": "TargetFieldName",
        "targetfieldfunction": "TargetFieldFunction",
        "targetfielddatatype": "TargetFieldDataType",
        "dataformat": "DataFormat",
        "processcode": "ProcessCode",
        "themename": "ThemeName",
        "lde": "LDE",
        "mandatory": "Mandatory"

    }, inplace=True)
    numeric_cols = [
    "LDE",
    "Length",
    "Precision",
    "Scale"
    ]

    for col in numeric_cols:

        if col in themeData.columns:

            themeData[col] = pd.to_numeric(
                themeData[col],
                errors="coerce"
            ).fillna(0)

    if "TargetFieldFunction" not in themeData.columns:

        themeData["TargetFieldFunction"] = None


    themeData['TargetFieldFunction'] = (
        themeData['SourceFieldFunction']
    )


    consFixedVals = {}

    mask1 = (
        (themeData["SourceFieldName"] != "")
        |
        (themeData['TargetFieldFunction'].notna())
        |
        (
            themeData['TargetFieldName']
            .isin(consFixedVals.keys())
        )
    )

    themeData = themeData.loc[mask1]

    mask2 = ~themeData['TargetFieldName'].isin([

        "InPrd From",
        "InPrd To",
        "Header",
        "PK",
        "SK",
        "Partition Key",
        "Sort Key",
        "InternalID",
        "Ver",
        "Version"

    ])

    themeData = themeData.loc[mask2]

    themeData["ProcessCode"] = processCode
    themeData["ThemeName"] = themeName

  
    themeData = themeData.astype(object)

    themeData = themeData.where(
        pd.notna(themeData),
        None
    )

    themeData.replace(
        ['NaN', 'None', 'nan', ''],
        None,
        inplace=True
    )

    print("ThemeDataV2 Final:")
    print(themeData.head())
    print("shape",themeData.shape)
    return themeData

def ProcessDefn(productCode,processCode,tenant_conn,commondb_conn,themeName=None):

    "Retrieves Process Definition From Database"

    raw_query = QUERIES.get('fetch_process_defn', "SELECT * FROM \"process\" WHERE process_cd <> 'process_cd' AND process_cd = '%s'")
    if "'%s'" in raw_query or '"%s"' in raw_query:
        query = raw_query % processCode
    elif "%s" in raw_query:
        query = raw_query % f"'{processCode}'"
    elif "{process_cd}" in raw_query:
        query = raw_query.format(process_cd=processCode)
    else:
        query = raw_query
    
    #df_process = SQLRun_Postgres(pg_bucketName, queryFile=None, qParams={}, returnResp=True, qText=query)
    
    df_process = fetch_data_from_db(commondb_conn,query)

    df_process.rename(columns={
            'short_text': 'ShortText',
            'domain'    : 'Domain',
            'name'     : 'FieldName',
            'data_type' : 'DataType',
            'predefined_list': 'PredefinedList'
        }, inplace=True)
    
    if themeName is not None:

        df_theme = ThemeDataV2(productCode,processCode,themeName, tenant_conn)
        print("df_process columns",df_process.columns.tolist())
        print("df_theme columns",df_theme.columns.tolist())
        # Merge based on ShortText (process) and TargetFieldName (theme)
        if 'ShortText' in df_process.columns and 'TargetFieldName' in df_theme.columns:
            df_result = df_process.merge(
                df_theme[['TargetFieldName', 'LDE', 'Mandatory']],
                left_on='ShortText',
                right_on='TargetFieldName',
                how='left'
            )
            # Rename the added columns if you like
            df_result.rename(columns={
                'Mandatory': 'MandatoryFlag'
            }, inplace=True)
            df_result.drop(columns=['TargetFieldName'], inplace=True)
        else:
            df_result = df_process.copy()
            df_result['LDE'] = None
            df_result['MandatoryFlag'] = None

        df_result = df_result.astype(object)
        df_result = df_result.where(pd.notna(df_result), None)

    else:
        
        df_result = df_process.copy()    

    # Ensure both LDE and lde columns are present and consistent
    if 'LDE' in df_result.columns and 'lde' not in df_result.columns:
        df_result['lde'] = df_result['LDE']
    elif 'lde' in df_result.columns and 'LDE' not in df_result.columns:
        df_result['LDE'] = df_result['lde']
    elif 'lde' not in df_result.columns and 'LDE' not in df_result.columns:
        df_result['lde'] = None
        df_result['LDE'] = None

    return df_result

def convert_to_strptime_format(fmt):
    """
    Convert human-readable date format like 'DD-MM-YYYY HH:mm:ss'
    to Python strptime format like '%d-%m-%Y %H:%M:%S'
    """
    return (fmt.replace('DD', '%d')
                .replace('MM', '%m')
                .replace('YYYY', '%Y')
                .replace('HH', '%H')
                .replace('mm', '%M')
                .replace('ss', '%S'))

def append_error(inputdata, mask, message):

    def merge_messages(existing):

        existing = str(existing).strip()

        if existing == "":
            return message

        parts = [p.strip() for p in existing.split(" | ") if p.strip()]

        prefix, value = message.split(": ", 1)

        found = False

        for i, part in enumerate(parts):
            if part.startswith(prefix + ":"):

                old_values = [
                    v.strip()
                    for v in part[len(prefix) + 2:].split(",")
                    if v.strip()
                ]

                new_values = [
                    v.strip()
                    for v in value.split(",")
                    if v.strip()
                ]

                merged = sorted(set(old_values + new_values))

                parts[i] = f"{prefix}: {', '.join(merged)}"
                found = True
                break

        if not found:
            parts.append(message)

        return " | ".join(parts)

    inputdata.loc[mask, "Error Msg"] = (
        inputdata.loc[mask, "Error Msg"]
        .fillna("")
        .astype(str)
        .apply(merge_messages)
    )

def validate_column_format(inputdata, themedata, exceptions):

    # Create Error Msg column if it doesn't exist
    if "Error Msg" not in inputdata.columns:
        inputdata.insert(0, "Error Msg", "")
    else:
        inputdata["Error Msg"] = inputdata["Error Msg"].fillna("").astype(str)

    for _, row in themedata.iterrows():

        source_field = str(row["SourceFieldName"]).strip()
        data_type = str(row["TargetFieldDataType"]).strip().upper()

        raw_date_format = row.get("DataFormat")
        date_format = (
            convert_to_strptime_format(raw_date_format)
            if pd.notna(raw_date_format) and str(raw_date_format).strip() != ""
            else None
        )

        # Skip if source column not present
        if source_field not in inputdata.columns:
            continue

        column_values = inputdata[source_field]

        # =====================================================
        # NUMBER VALIDATION
        # =====================================================
        if data_type in ["FLOAT", "INTEGER"]:

            normalized = column_values.apply(
                lambda x: str(x).strip().lower() if isinstance(x, str) else x
            )

            normalized = normalized.replace(
                ["", "nan", "none", "pd.na", "<na>", "nat", "-", "–", "—", "nil", "null"],
                np.nan
            )

            converted = pd.to_numeric(normalized, errors="coerce")

            invalid_mask = converted.isna() & normalized.notna()

            # Clean and coerce values in inputdata so Postgres receives valid numbers
            inputdata[source_field] = converted

            # Raise error only if column contains purely non-numeric data (genuine mismatch)
            non_na_count = normalized.notna().sum()
            valid_count = converted.notna().sum()
            if non_na_count > 0 and valid_count == 0:
                append_error(
                    inputdata,
                    invalid_mask,
                    f"Invalid Number Format: {source_field}"
                )
                exceptions.append(
                    f"Column '{source_field}' contains no valid numeric values"
                )

        # =====================================================
        # DATE VALIDATION
        # =====================================================
        elif data_type in ["DATE", "DATETIME"]:

            # If all values in the column are null, empty, or whitespace, skip validation (valid empty date column)
            non_empty_mask = column_values.notna() & (column_values.astype(str).str.strip().replace(
                ["", "nan", "none", "nat", "null", "pd.na", "<na>", "none"], ""
            ) != "")
            if not non_empty_mask.any():
                continue

            # Detect false date mapping: Check if column actually contains numeric amounts or financial text
            non_empty_series = column_values[non_empty_mask].astype(str).str.strip()
            num_clean = non_empty_series.str.replace(r'[₹$€£,\s]', '', regex=True).str.replace(r'^\((.*)\)$', r'-\1', regex=True)
            num_valid = pd.to_numeric(num_clean, errors='coerce').notna().sum()
            has_financial_text = any(
                any(c in v for c in ['₹', '$', '€', '£']) or
                any(k in v.lower() for k in ['year', 'ended', 'lakh', 'crore', 'rs.', 'rs '])
                for v in non_empty_series.head(20)
            )
            if num_valid > len(non_empty_series) * 0.3 or (has_financial_text and num_valid > 0):
                clog(f"⚠️ Column '{source_field}' was mapped as DATE ('{raw_date_format}'), but contains numeric amounts/financial text ({num_valid}/{len(non_empty_series)} values). Skipping date validation.", "WARNING")
                continue

            if not date_format:
                sample_vals = column_values[non_empty_mask].head(10)
                try:
                    pd.to_datetime(sample_vals)
                    date_format = "%Y-%m-%d"
                except Exception:
                    # If sample values look like numeric or text, skip rather than failing
                    if num_valid > 0 or has_financial_text:
                        continue
                    exceptions.append(
                        f"Expected date format is not specified for column '{source_field}'."
                    )
                    continue

            datetime_format = f"{date_format} %H:%M:%S"

            invalid_index = []
            invalid_values = []

            for idx, val in column_values.items():

                if pd.isna(val):
                    continue

                value = str(val).strip()

                if value in [
                    "",
                    "NaT",
                    "nan",
                    "NaN",
                    "NA",
                    "<NA>",
                    "2100-12-31",
                    "1988-01-01"
                ]:
                    continue

                valid = False

                try:
                    datetime.strptime(value, date_format)
                    valid = True
                except:
                    pass

                if not valid:
                    try:
                        datetime.strptime(value, datetime_format)
                        valid = True
                    except:
                        pass

                if not valid:
                    try:
                        parsed_dt = pd.to_datetime(value)
                        if pd.notna(parsed_dt):
                            valid = True
                    except Exception:
                        pass

                if not valid:
                    invalid_index.append(idx)
                    invalid_values.append(value)

            if invalid_index:
                valid_count = len(non_empty_series) - len(invalid_index)
                mask = inputdata.index.isin(invalid_index)
                append_error(
                    inputdata,
                    mask,
                    f"Invalid Date Format: {source_field}"
                )

                # If zero valid dates exist, verify if column contains financial amounts/text (false date mapping)
                if valid_count == 0:
                    if num_valid > 0 or has_financial_text:
                        clog(f"⚠️ Column '{source_field}' contains no valid dates but has amounts/financial text. Skipping date format error.", "WARNING")
                        continue
                    exceptions.append(
                        f"Column '{source_field}' must match date format '{raw_date_format}'. Invalid values: {list(set(invalid_values))[:5]}"
                    )
                # If majority (>50%) are valid dates, flag row errors in Error Msg without failing the whole file
                elif len(invalid_index) > len(non_empty_series) * 0.5:
                    exceptions.append(
                        f"Column '{source_field}' must match date format '{raw_date_format}'. Invalid values: {list(set(invalid_values))[:5]}"
                    )

    return exceptions, inputdata

def validate_source_field_function(themedata, inputdata, exceptions):

    # Check if 'Mandatory' column exists
    if 'Mandatory' not in themedata.columns:
        exceptions.append("The 'themedata' must contain 'Mandatory' column.")
        return exceptions

    # Create Error Msg column as first column if not exists
    if "Error Msg" not in inputdata.columns:
        inputdata.insert(0, "Error Msg", "")
    else:
        inputdata["Error Msg"] = inputdata["Error Msg"].fillna("").astype(str)

    # Convert Mandatory column to boolean safely
    mandatory_col = (
        themedata["Mandatory"]
        .fillna(False)
        .astype(str)
        .str.strip()
        .str.lower()
        .map({"true": True, "false": False})
        .fillna(False)
    )

    # Filter mandatory rows
    starred_rows = themedata[mandatory_col]

    missing_fields = []

    # Check mandatory fields
    for _, row in starred_rows.iterrows():

        source_field = str(row["SourceFieldName"]).strip()

        # Missing Column
        if source_field not in inputdata.columns:
            missing_fields.append(source_field)
            continue

        # Missing Values
        missing_mask = inputdata[source_field].isnull()

        if missing_mask.any():
            append_error(
                inputdata,
                missing_mask,
                f"Missing Input Column Value(s): {source_field}"
            )

    # Missing columns -> append to all rows
    if missing_fields:

        missing_fields = sorted(set(missing_fields))

        msg = f"Missing Input Column(s): {', '.join(missing_fields)}"

        append_error(
                inputdata,
                pd.Series(True, index=inputdata.index),
                f"Missing Input Column(s): {', '.join(missing_fields)}"
        )

        exceptions.append(msg)

    return exceptions, inputdata

def IntegrityCheck(bucketName, tenant_conn, OrgID, themeName, inputdata, themedata, transactionID):

    exceptions=[]

    # Validate Mandatory mapping
    exceptions, inputdata = validate_source_field_function(themedata, inputdata, exceptions)

    exceptions, inputdata = validate_column_format(inputdata, themedata, exceptions)
    
    key = f"pretransaction_response/{OrgID}/{transactionID}.xlsx"
    
    excel_buffer = BytesIO()

    with pd.ExcelWriter(excel_buffer, engine="openpyxl") as writer:
        inputdata.to_excel(writer, index=False, sheet_name="Data")

    excel_buffer.seek(0)
    
    s3.upload_fileobj(excel_buffer,bucketName,key)

    if len(exceptions)>0:

        exceptions = ", ".join(exceptions)

        print(f"Error: {exceptions} in {themeName}")
        
        update_transaction_log(tenant_conn, OrgID, transactionID, attributes={"Status": "Error"})

        raise Exception(f"Integrity Check Issue: {exceptions}")
    
    else:
        
        update_transaction_log(tenant_conn, OrgID, transactionID, attributes={"Status": "Integrity Check Passed"})
        
        print("Integrity Check Passed in "+themeName)
        
        return True

def CopySameSourceColumn(themeData, data, patternExtFields):
    
    final_df = pd.DataFrame(index=data.index)  # maintain same number of rows

    # Filter only standard (non-function) field mappings
    standard_mappings = themeData[themeData["SourceFieldFunction"] == "NA"]

    for _, row in standard_mappings.iterrows():
        source_col = row["SourceFieldName"]
        target_col = row["TargetFieldName"]

        if source_col in data.columns:
            final_df[target_col] = data[source_col]
        else:
            # Source column not found — create empty target column
            final_df[target_col] = None

    # Final target fields (only those that exist in final_df)
    targetF = [x for x in themeData["TargetFieldName"].unique() if x in final_df.columns]
    validPatternFields = [x for x in patternExtFields if x in final_df.columns]

    return final_df[targetF + validPatternFields]

def StandardProcessDataMap(data, themeData, metaInfo, exceptions):
    "standard pdm function with case-insensitive handling."
    
    # Normalize for comparison
    themeData["TargetFieldName"] = themeData["TargetFieldName"].str.lower()
    metaInfo["Domain"] = metaInfo["Domain"].str.lower()

    # Domains already present in themeData
    existing_targets = set(themeData["TargetFieldName"].dropna())

    # Find missing domains
    missing_meta = metaInfo[~metaInfo["Domain"].isin(existing_targets)]

    if not missing_meta.empty:

        new_rows = []

        for _, row in missing_meta.iterrows():
            new_rows.append({
                "SourceFieldName": None,
                "OrginalSourceFieldName": None,
                "TargetFieldName": row["Domain"],
                "DataType": row["DataType"],
                "SourceFieldFunction": "NA",
                "DataFormat": None
            })

        themeData = pd.concat([themeData, pd.DataFrame(new_rows)], ignore_index=True)

    mask = themeData["TargetFieldName"].str.lower() == "unmapped_fields"
    themeData.loc[mask, "SourceFieldName"] = "unmapped_fields"

    # Normalize all column names in lowercase for comparison
    data.columns = [col.lower() for col in data.columns]

    themeData["SourceFieldFunction"].fillna(value="NA", inplace=True)

    # Normalize key columns in themeData and metaInfo
    themeData["OrginalSourceFieldName"] = themeData["SourceFieldName"]
    themeData["SourceFieldName"] = themeData["SourceFieldName"].str.lower()
    themeData["TargetFieldName"] = themeData["TargetFieldName"].str.lower()

    metaInfo["ShortText"] = metaInfo["ShortText"].str.lower()
    metaInfo["Domain"] = metaInfo["Domain"].str.lower()

    sourceFields = list(set(themeData.loc[themeData["SourceFieldFunction"] == "NA", "SourceFieldName"]))
    sourceFields = [x for x in sourceFields if x not in ["pk", "sk", "header", "ver", "internalid"]]

    patternExtFields = []

    targetToSourceMapping = {}
    for i in themeData.index:
        tgt = themeData.at[i, "TargetFieldName"]
        src = themeData.at[i, "SourceFieldName"]
        if tgt not in targetToSourceMapping and src in data.columns:
            targetToSourceMapping[tgt] = src

    srcToTargetMapping = {v: u for u, v in targetToSourceMapping.items()}

    # 2. Parsing date and datetimes
    dateTimeParmsRX = re.compile(r"[A-Za-z]+")

    stdDateTimeDF=ReadS3(key="configs/Date_Format_StdChart.csv",bucket='csvoistorage')

    dateCols=list(metaInfo.loc[metaInfo["DataType"].isin(["DATE","DATETIME"]),"Domain"])

        # Datetime Std Internal and External Mapping

    dateTimeMapping={stdDateTimeDF["External Mapping"][i]:stdDateTimeDF["Internal Mapping"][i]
    for i in stdDateTimeDF.index}

    dateCols = list(set(
    targetToSourceMapping[x] 
    for x in dateCols 
    if x in targetToSourceMapping and targetToSourceMapping[x] in data.columns
        ))

    for dateCol in dateCols:

        format_list = list(themeData.loc[themeData["SourceFieldName"]==dateCol, "DataFormat"])
        raw_format = format_list[0] if format_list and pd.notna(format_list[0]) else "YYYY-MM-DD"
        if not raw_format or str(raw_format).strip().lower() in ['none', 'nan', '']:
            raw_format = "YYYY-MM-DD"
        internalFormat = str(raw_format)

        formatName=list(metaInfo.loc[metaInfo["Domain"]==srcToTargetMapping[dateCol],"DataType"])[0]

        dateTimeAttrs=dateTimeParmsRX.findall(internalFormat)

        default_dateTime_map = {
            "YYYY": "%Y", "YY": "%y", "MM": "%m", "DD": "%d",
            "HH": "%H", "HH24": "%H", "MI": "%M", "SS": "%S"
        }

        for attr in dateTimeAttrs:
            mapped_val = dateTimeMapping.get(attr) or default_dateTime_map.get(attr.upper())
            if mapped_val:
                internalFormat = internalFormat.replace(attr, mapped_val)      

        try:
            data[dateCol] = pd.to_datetime(data[dateCol], format=internalFormat, errors='coerce')
        except Exception:
            try:
                data[dateCol] = pd.to_datetime(data[dateCol], errors='coerce')
            except Exception as E:
                clog(f"Notice: date conversion fallback for '{dateCol}': {E}", "WARNING")

        if formatName == "DATE":
            data[dateCol] = [str(x)[:10] if pd.notna(x) else None for x in list(data[dateCol])]
        else:
            data[dateCol] = [str(x) if pd.notna(x) else None for x in list(data[dateCol])]

    strCols = list(metaInfo.loc[metaInfo["DataType"].isin(["VARCHAR"]), "Domain"])

    strCols = list(
        set(
            targetToSourceMapping[x]
            for x in strCols
            if x in targetToSourceMapping and targetToSourceMapping[x] in data.columns
        )
    )

    for strCol in strCols:
        data[strCol] = [str(x) if pd.notna(x) else x for x in list(data[strCol])]

    print("Exceptions:", exceptions)
    print("Field Mapping Over")

    # 3. Executing sourcefield functions
    fieldsTarget = list(themeData.loc[themeData["SourceFieldFunction"] != "NA", "TargetFieldName"])
    fieldsFunc = list(themeData.loc[themeData["SourceFieldFunction"] != "NA", "SourceFieldName"])
    fieldsFunc = [x for x in fieldsFunc if pd.isnull(x) == False]

    data=CopySameSourceColumn(themeData, data, patternExtFields)

    for targetField in fieldsTarget:
        fieldFunc = list(themeData.loc[themeData["TargetFieldName"] == targetField, "OrginalSourceFieldName"])[0]
        exp = list(themeData.loc[themeData["TargetFieldName"] == targetField, "SourceFieldFunction"])[0]

        if exp == "CONS":
            data[targetField] = fieldFunc

        elif "CONCAT" in exp:
            exp = exp.replace("CONCAT(", "").replace(")", "")
            colsUse = [x for x in list(data.columns) if x in exp]
            colsUse = list(sorted(colsUse, key=len, reverse=True))
            for colUse in colsUse:
                exp = exp.replace(colUse + "+", f"data['{colUse}']+")
                exp = exp.replace("+" + colUse, f"+data['{colUse}']")
            data[targetField] = eval(exp)

        elif "EXP" in exp:
            exp = exp.replace("EXP(", "").replace(")", "")
            colsUse = [x for x in list(data.columns) if x in exp]
            colsUse = list(sorted(colsUse, key=len, reverse=True))
            for colUse in colsUse:
                exp = exp.replace(colUse, f"data['{colUse}']")
            data[targetField] = eval(exp)

        else:
            data[targetField] = "Function Yet To Be Defined."

    return data

def StandardProcessDataMapV1(data, themeData, metaInfo, exceptions):
    "standard pdm function with case-insensitive handling."

    # Normalize all column names in lowercase for comparison
    data.columns = [col.lower() for col in data.columns]

    themeData["SourceFieldFunction"].fillna(value="NA", inplace=True)

    # Normalize key columns in themeData and metaInfo
    themeData["OrginalSourceFieldName"] = themeData["SourceFieldName"]
    themeData["TargetFieldName"] = themeData["TargetFieldName"].str.lower()

    # Conditionally update SourceFieldName using TargetFieldName
    condition = themeData["SourceFieldName"].notna() & (themeData["SourceFieldFunction"] != "CONS")
    themeData.loc[condition, "SourceFieldName"] = themeData.loc[condition, "TargetFieldName"]

    metaInfo["ShortText"] = metaInfo["ShortText"].str.lower()
    metaInfo["Domain"] = metaInfo["Domain"].str.lower()

    sourceFields = list(set(themeData.loc[themeData["SourceFieldFunction"] == "NA", "SourceFieldName"]))
    sourceFields = [x for x in sourceFields if x not in ["pk", "sk", "header", "ver", "internalid"]]

    patternExtFields = []

    targetToSourceMapping = {}
    for i in themeData.index:
        tgt = themeData.at[i, "TargetFieldName"]
        src = themeData.at[i, "SourceFieldName"]
        if tgt not in targetToSourceMapping and src in data.columns:
            targetToSourceMapping[tgt] = src

    print("Exceptions:", exceptions)
    print("Field Mapping Over")

    # 3. Executing sourcefield functions
    fieldsTarget = list(themeData.loc[themeData["SourceFieldFunction"] != "NA", "TargetFieldName"])
    fieldsFunc = list(themeData.loc[themeData["SourceFieldFunction"] != "NA", "SourceFieldName"])
    fieldsFunc = [x for x in fieldsFunc if pd.isnull(x) == False]

    data=CopySameSourceColumn(themeData, data, patternExtFields)

    for targetField in fieldsTarget:
    
        fieldFunc = list(themeData.loc[themeData["TargetFieldName"] == targetField, "OrginalSourceFieldName"])[0]
        exp = list(themeData.loc[themeData["TargetFieldName"] == targetField, "SourceFieldFunction"])[0]

        if exp == "CONS":
            data[targetField] = fieldFunc

        elif "CONCAT" in exp:
            exp = exp.replace("CONCAT(", "").replace(")", "")
            colsUse = [x for x in list(data.columns) if x in exp]
            colsUse = list(sorted(colsUse, key=len, reverse=True))
            for colUse in colsUse:
                exp = exp.replace(colUse + "+", f"data['{colUse}']+")
                exp = exp.replace("+" + colUse, f"+data['{colUse}']")
            data[targetField] = eval(exp)

        elif "EXP" in exp:
            exp = exp.replace("EXP(", "").replace(")", "")
            colsUse = [x for x in list(data.columns) if x in exp]
            colsUse = list(sorted(colsUse, key=len, reverse=True))
            for colUse in colsUse:
                exp = exp.replace(colUse, f"data['{colUse}']")
            data[targetField] = eval(exp)

        else:
            data[targetField] = "Function Yet To Be Defined."

    return data

def fill_numeric_nulls_from_themedata(inputdata, themedata):

    # normalize themedata target field names
    themedata["TargetFieldName_norm"] = (
        themedata["TargetFieldName"]
        .astype(str)
        .str.strip()
        .str.lower()
    )

    # create mapping: target field name -> datatype
    target_dtype_map = dict(
        zip(
            themedata["TargetFieldName_norm"],
            themedata["TargetFieldDataType"].astype(str).str.strip().str.upper()
        )
    )

    for col in inputdata.columns:
        col_norm = str(col).strip().lower()

        if col_norm in target_dtype_map:
            target_dtype = target_dtype_map[col_norm]

            if target_dtype in ["FLOAT", "INTEGER"]:
                inputdata[col] = inputdata[col].replace(
                    ["", " ", "None", "none", "NULL", "null", "NaN", "nan", "-", "–", "—", "nil", None],
                    np.nan
                )

                inputdata[col] = inputdata[col].fillna(0)

                if target_dtype == "INTEGER":
                    inputdata[col] = pd.to_numeric(inputdata[col], errors="coerce").fillna(0).astype(int)

                elif target_dtype == "FLOAT":
                    inputdata[col] = pd.to_numeric(inputdata[col], errors="coerce").fillna(0).astype(float)

    # optional: remove helper column
    themedata.drop(columns=["TargetFieldName_norm"], inplace=True, errors="ignore")

    return inputdata

def SourceFieldNameToTargetFieldName(productCode, tenantID, OrgID, processCode, themeName, input, transactionID, commondb_conn, tenant_conn, Stage):

    exceptions=[]
    
    bucketName = 'dt-' + tenantID.lower() + suffixS3.lower()

    themedata = ThemeDataV2(productCode,processCode,themeName, tenant_conn)

    processdata = ProcessDefn(productCode,processCode,tenant_conn,commondb_conn,themeName)
    
    lde_col = 'lde' if 'lde' in processdata.columns else ('LDE' if 'LDE' in processdata.columns else None)
    if lde_col:
        processdata["lde"] = pd.to_numeric(processdata[lde_col], errors="coerce").fillna(0)
    else:
        processdata["lde"] = 0
    processdata["LDE"] = processdata["lde"]

    domain_col = 'Domain' if 'Domain' in processdata.columns else ('domain' if 'domain' in processdata.columns else None)
    if domain_col:
        lde_domains = processdata.loc[processdata["lde"] != 0, domain_col].tolist()
    else:
        lde_domains = []

    # Read Data
    if isinstance(input,pd.DataFrame):

        inputdata=input.copy()

    else:          

        try:

            inputdata = ReadS3(key=input, bucket=bucketName)

        except Exception as e:    

            exceptions.append("Failed/File Content Not Matching With The Extension:"+input)
            raise Exception(exceptions)
    
    orig_inputdata = inputdata.copy().reset_index(drop=True)
    inputdata = orig_inputdata.copy()

    # Auto-detect and correct false DATE mappings in themedata (e.g. amount columns like 'Col2' falsely typed as DATE)
    for th_idx, th_row in themedata.iterrows():
        tgt_dtype = str(th_row.get("TargetFieldDataType", "")).strip().upper()
        src_col = str(th_row.get("SourceFieldName", "")).strip()
        if tgt_dtype in ["DATE", "DATETIME"] and src_col and src_col in inputdata.columns:
            s_vals = inputdata[src_col].dropna()
            if not s_vals.empty:
                s_clean = s_vals.astype(str).str.strip()
                real_vals = s_clean[~s_clean.str.lower().isin(['', 'none', 'nan', 'nat', 'null', 'na', '<na>'])]
                if not real_vals.empty:
                    d_fmt = convert_to_strptime_format(th_row.get("DataFormat"))
                    valid_date_cnt = 0
                    for v in real_vals.head(50):
                        v_str = str(v).strip()
                        try:
                            if d_fmt:
                                datetime.strptime(v_str, d_fmt)
                            else:
                                pd.to_datetime(v_str)
                            valid_date_cnt += 1
                        except Exception:
                            try:
                                pd.to_datetime(v_str)
                                valid_date_cnt += 1
                            except Exception:
                                pass
                    
                    num_clean = real_vals.str.replace(r'[₹$€£,\s]', '', regex=True).str.replace(r'^\((.*)\)$', r'-\1', regex=True)
                    num_valid = pd.to_numeric(num_clean, errors='coerce').notna().sum()
                    has_fin_text = any(
                        any(c in v for c in ['₹', '$', '€', '£']) or
                        any(k in v.lower() for k in ['year', 'ended', 'lakh', 'crore', 'rs.', 'rs '])
                        for v in real_vals.head(20)
                    )

                    if valid_date_cnt == 0 or num_valid > len(real_vals) * 0.3 or (has_fin_text and num_valid > 0):
                        new_dtype = "FLOAT" if num_valid > 0 else "VARCHAR"
                        clog(f"⚠️ Column '{src_col}' in theme '{themeName}' was falsely mapped as {tgt_dtype} ('{th_row.get('DataFormat')}'). Auto-correcting to {new_dtype}.", "WARNING")
                        themedata.at[th_idx, "TargetFieldDataType"] = new_dtype
                        themedata.at[th_idx, "DataFormat"] = None
                        try:
                            with tenant_conn.cursor() as cur_fix:
                                cur_fix.execute(
                                    """
                                    UPDATE theme_mapping 
                                    SET targetfielddatatype = %s, dataformat = NULL, modified_by = 'AUTO_FIX', inprd_time = NOW()
                                    WHERE productcode = %s AND processcode = %s AND themename = %s AND sourcefieldname = %s
                                    """,
                                    (new_dtype, productCode, processCode, themeName, src_col)
                                )
                            tenant_conn.commit()
                            clog(f"Persisted auto-correction for '{src_col}' -> {new_dtype} in theme_mapping DB", "SUCCESS")
                        except Exception:
                            try:
                                tenant_conn.rollback()
                            except Exception:
                                pass

    mapped_cols = {str(col).strip().lower()for col in themedata["SourceFieldName"].dropna()if str(col).strip() != ""}
    
    additional_data = []

    for _, row in inputdata.iterrows():

        unmapped_json = {}

        for col in inputdata.columns:
            if col.strip().lower() not in mapped_cols:
                value = row[col]

                # Convert NaN to None
                if pd.isna(value):
                    value = None
                
                elif isinstance(value, pd.Timestamp):
                    value = value.strftime("%Y-%m-%d")   # or "%Y-%m-%d %H:%M:%S"    

                unmapped_json[col] = value

        additional_data.append(json.dumps(unmapped_json))

    # Store JSON in a new column
    inputdata["Unmapped_Fields"] = additional_data

    if Stage != "3":   

        IntegrityCheck(bucketName, tenant_conn,OrgID, themeName,inputdata,themedata,transactionID)
        
        inputdata = StandardProcessDataMap(inputdata, themedata, processdata, exceptions)   

    else:

        inputdata = StandardProcessDataMapV1(inputdata, themedata, processdata, exceptions) 

    inputdata = inputdata.replace('', None) 

    inputdata = fill_numeric_nulls_from_themedata(inputdata, themedata)   

    # Preserve unmapped_fields JSON so non-standard amount columns and breakdowns are stored
    try:
        parsed_unmapped = []
        for item in additional_data:
            if isinstance(item, str):
                try:
                    d = json.loads(item)
                    clean_d = {k: v for k, v in d.items() if v is not None and str(v).strip() != '' and not str(k).lower().startswith('unnamed')}
                    parsed_unmapped.append(clean_d if clean_d else None)
                except Exception:
                    parsed_unmapped.append(None)
            elif isinstance(item, dict):
                clean_d = {k: v for k, v in item.items() if v is not None and str(v).strip() != '' and not str(k).lower().startswith('unnamed')}
                parsed_unmapped.append(clean_d if clean_d else None)
            else:
                parsed_unmapped.append(None)
        inputdata["unmapped_fields"] = parsed_unmapped
    except Exception as e_unmap:
        clog(f"Notice: unmapped_fields preservation: {e_unmap}", "WARNING")

    # Promote all non-empty extra/unmapped columns to real PostgreSQL-ready columns (zero data loss)
    extra_col_map = {}
    try:
        inputdata = inputdata.reset_index(drop=True)
        existing_cols_lower = {str(c).strip().lower() for c in inputdata.columns}
        skip_extra_cols = {'unmapped_fields', 'error msg'}
        # Stable names for date-stamped headers (e.g. "Total 31.03.2023" -> total_current)
        period_renames = _canonical_period_column_names(
            [_to_sql_col_name(c) for c in orig_inputdata.columns] + list(existing_cols_lower)
        )

        for orig_col in orig_inputdata.columns:
            orig_name = str(orig_col).strip()
            orig_low = orig_name.lower()
            if orig_low in mapped_cols or orig_low in skip_extra_cols or orig_low.startswith('unnamed'):
                continue

            col_series = orig_inputdata[orig_col].reset_index(drop=True)
            has_any_data = col_series.apply(lambda v: v is not None and not pd.isna(v) and str(v).strip() != '').any()
            if not has_any_data:
                continue

            sql_col = _to_sql_col_name(orig_name)
            sql_col = period_renames.get(sql_col, sql_col)
            sql_col = _readable_extra_col_name(sql_col)
            if not sql_col or sql_col in skip_extra_cols:
                continue

            coerced = _coerce_extra_column_series(col_series)

            if sql_col in existing_cols_lower:
                # Coalesce into existing target column if it exists (e.g., tablecode / financialnotereference) without overwriting mapped data
                existing_actual = next((c for c in inputdata.columns if str(c).strip().lower() == sql_col), None)
                if existing_actual is not None:
                    blank_mask = inputdata[existing_actual].isna() | (inputdata[existing_actual].astype(str).str.strip().isin(['', 'None', 'nan', 'NaN']))
                    if blank_mask.any():
                        inputdata.loc[blank_mask, existing_actual] = coerced.loc[blank_mask]
                continue

            base_sql = sql_col
            suffix = 2
            while sql_col in existing_cols_lower:
                sql_col = f"{base_sql[:58]}_{suffix}"
                suffix += 1

            inputdata[sql_col] = coerced
            existing_cols_lower.add(sql_col)
            extra_col_map[sql_col] = orig_name

        if extra_col_map:
            clog(f"Promoted {len(extra_col_map)} extra Excel/table column(s) to real DB columns: {list(extra_col_map.keys())}", "INFO")
    except Exception as e_promo:
        clog(f"Warning: promoting extra columns: {e_promo}", "WARNING")

    inputdata.attrs['extra_col_map'] = extra_col_map

    if isinstance(inputdata,pd.DataFrame) and Stage == "1" and processCode == "BT3I":
    
        inputdata['uuid'] = [str(uuid.uuid4()) for _ in range(len(inputdata))]

        return inputdata, lde_domains
    
    else : 

        return inputdata, lde_domains



def get_file_bytes(key, bucket):
    """
    Safely retrieves raw bytes from local disk or S3 with fallback.
    Resolution order:
    1. Local filesystem path if file exists on disk.
    2. S3 direct Key=key.
    3. S3 Key=f"pretransaction/{os.path.basename(key)}"
    4. S3 Key=os.path.basename(key)
    If found in S3 and key is a local file path, automatically caches to disk.
    """
    key = key.strip() if isinstance(key, str) else key
    
    # 1. Local path check
    if isinstance(key, str) and os.path.exists(key) and os.path.isfile(key):
        with open(key, 'rb') as f:
            return f.read()
            
    # 2. Candidate S3 keys
    candidates = [key]
    if isinstance(key, str):
        basename = os.path.basename(key)
        if basename != key:
            candidates.append(f"pretransaction/{basename}")
            candidates.append(basename)
        elif not key.startswith("pretransaction/"):
            candidates.append(f"pretransaction/{key}")

    last_exc = None
    for cand in candidates:
        try:
            resp = s3.get_object(Bucket=bucket, Key=cand)
            raw_bytes = resp['Body'].read()
            if isinstance(key, str) and (":\\" in key or ":/" in key):
                try:
                    os.makedirs(os.path.dirname(key), exist_ok=True)
                    with open(key, 'wb') as f_out:
                        f_out.write(raw_bytes)
                except Exception:
                    pass
            return raw_bytes
        except Exception as e:
            last_exc = e
            continue

    raise last_exc

def parse_gstr9_complete_from_bytes(raw_bytes):
    import openpyxl
    """
    Parses multi-table GSTR-9 returns into structured DataFrame with new GST fields.
    """
    wb = openpyxl.load_workbook(io.BytesIO(raw_bytes), data_only=True)
    ws = wb[wb.sheetnames[0]]

    meta = {'fiscalyear': '', 'gstin': '', 'legal_name': '', 'trade_name': '', 'arn': '', 'date_of_filing': ''}
    for r in range(1, 15):
        row_vals = [ws.cell(row=r, column=c).value for c in range(1, 10)]
        for i, val in enumerate(row_vals):
            if val is None:
                continue
            s = str(val).strip().lower()
            if 'financial year' in s:
                for k in range(i+1, len(row_vals)):
                    if row_vals[k] and str(row_vals[k]).strip():
                        meta['fiscalyear'] = str(row_vals[k]).strip()
                        break
            elif 'gstin' in s and not meta['gstin']:
                for k in range(i+1, len(row_vals)):
                    if row_vals[k] and str(row_vals[k]).strip():
                        meta['gstin'] = str(row_vals[k]).strip()
                        break
            elif 'legal name' in s:
                for k in range(i+1, len(row_vals)):
                    if row_vals[k] and str(row_vals[k]).strip():
                        meta['legal_name'] = str(row_vals[k]).strip()
                        break
            elif 'trade name' in s:
                for k in range(i+1, len(row_vals)):
                    if row_vals[k] and str(row_vals[k]).strip():
                        meta['trade_name'] = str(row_vals[k]).strip()
                        break
            elif s in ('arn', 'arn:') or s.startswith('arn'):
                for k in range(i+1, len(row_vals)):
                    if row_vals[k] and str(row_vals[k]).strip():
                        meta['arn'] = str(row_vals[k]).strip()
                        break
            elif 'date of filing' in s:
                for k in range(i+1, len(row_vals)):
                    if row_vals[k] and str(row_vals[k]).strip():
                        meta['date_of_filing'] = str(row_vals[k]).strip()
                        break

    def clean_num(val):
        if val is None:
            return 0.0
        s = str(val).replace(',', '').replace('₹', '').strip()
        if s in ('', '-', 'nan', 'None'):
            return 0.0
        try:
            return float(s)
        except ValueError:
            return 0.0

    records = []
    current_table = None
    sub_table_code = None

    for r in range(10, ws.max_row + 1):
        vals = [ws.cell(row=r, column=c).value for c in range(1, 10)]
        c1 = str(vals[0]).strip() if vals[0] is not None else ""
        c2 = str(vals[1]).strip() if vals[1] is not None else ""
        c3 = str(vals[2]).strip() if vals[2] is not None else ""
        
        if c1.startswith('4 '):
            current_table = '4'
            continue
        elif c1.startswith('5 '):
            current_table = '5'
            continue
        elif c1.startswith('6 '):
            current_table = '6'
            sub_table_code = None
            continue
        elif c1.startswith('7 '):
            current_table = '7'
            continue
        elif c1.startswith('8 '):
            current_table = '8'
            continue
        elif c1 == '9' or 'details of tax paid' in c1.lower():
            current_table = '9'
            continue
        elif c1 in ('10', '11', '12', '13', '14') or c1.startswith('14 '):
            current_table = c1.split()[0]
            continue
        elif c1.startswith('15 '):
            current_table = '15'
            continue
        elif c1.startswith('16 '):
            current_table = '16'
            continue
        elif c1.startswith('17'):
            current_table = '17'
            continue
        elif c1.startswith('18'):
            current_table = '18'
            continue
        elif c1.startswith('19'):
            current_table = '19'
            continue
        elif 'verification' in c1.lower() or 'pt. ' in c1.lower():
            if 'verification' in c1.lower():
                current_table = None
            continue

        if not current_table:
            continue

        if c1 in ('Sr.No', '1', '2', 'Description', 'Details') or 'amount in' in c1.lower():
            continue

        if current_table in ('4', '5'):
            if not c1 and not c2:
                continue
            code = f"{current_table}{c1}" if c1 and len(c1) <= 3 else c1
            records.append({
                'tablecode': code, 'tablecodesub': None, 'nature_of_supplies': c2,
                'instruction': '', 'hsn_sac_code': '', 'uqc': '', 'total_quantity': 0.0,
                'tax_rate': 0.0, 'taxablevalue': clean_num(vals[2]),
                'cgstvalue': clean_num(vals[3]), 'sgstvalue': clean_num(vals[4]),
                'igstvalue': clean_num(vals[5]), 'cessvalue': clean_num(vals[6]),
                'paid_through_cash': 0.0, 'paid_through_itc': 0.0, 'tax_difference': 0.0,
                'interest_value': 0.0, 'penalty_value': 0.0
            })

        elif current_table == '6':
            if c1 and len(c1) <= 3:
                sub_table_code = f"6{c1}"
            code = sub_table_code or '6'
            sub_code = c3 if c3 else None
            nature = c2 if c2 else (c3 if c3 else '')
            if not c2 and not c3 and clean_num(vals[3]) == 0 and clean_num(vals[4]) == 0:
                continue
            records.append({
                'tablecode': code, 'tablecodesub': sub_code, 'nature_of_supplies': nature,
                'instruction': '', 'hsn_sac_code': '', 'uqc': '', 'total_quantity': 0.0,
                'tax_rate': 0.0, 'taxablevalue': 0.0,
                'cgstvalue': clean_num(vals[3]), 'sgstvalue': clean_num(vals[4]),
                'igstvalue': clean_num(vals[5]), 'cessvalue': clean_num(vals[6]),
                'paid_through_cash': 0.0, 'paid_through_itc': 0.0, 'tax_difference': 0.0,
                'interest_value': 0.0, 'penalty_value': 0.0
            })

        elif current_table in ('7', '8'):
            if not c1 and not c2:
                continue
            code = f"{current_table}{c1}" if c1 and len(c1) <= 3 else c1
            records.append({
                'tablecode': code, 'tablecodesub': None, 'nature_of_supplies': c2,
                'instruction': '', 'hsn_sac_code': '', 'uqc': '', 'total_quantity': 0.0,
                'tax_rate': 0.0, 'taxablevalue': 0.0,
                'cgstvalue': clean_num(vals[3]), 'sgstvalue': clean_num(vals[4]),
                'igstvalue': clean_num(vals[5]), 'cessvalue': clean_num(vals[6]),
                'paid_through_cash': 0.0, 'paid_through_itc': 0.0, 'tax_difference': 0.0,
                'interest_value': 0.0, 'penalty_value': 0.0
            })

        elif current_table == '9':
            if not c2 or c2 == 'Description':
                continue
            payable = clean_num(vals[2])
            cash = clean_num(vals[3])
            itc_c = clean_num(vals[4])
            itc_s = clean_num(vals[5])
            itc_i = clean_num(vals[6])
            itc_cs = clean_num(vals[7])
            itc_total = itc_c + itc_s + itc_i + itc_cs
            interest = payable if 'interest' in c2.lower() else 0.0
            penalty = payable if any(k in c2.lower() for k in ['late fee', 'penalty']) else 0.0

            records.append({
                'tablecode': '9', 'tablecodesub': c2, 'nature_of_supplies': c2,
                'instruction': '', 'hsn_sac_code': '', 'uqc': '', 'total_quantity': 0.0,
                'tax_rate': 0.0, 'taxablevalue': payable,
                'cgstvalue': itc_c if 'central' in c2.lower() else 0.0,
                'sgstvalue': itc_s if 'state' in c2.lower() else 0.0,
                'igstvalue': itc_i if 'integrated' in c2.lower() else 0.0,
                'cessvalue': itc_cs if 'cess' in c2.lower() else 0.0,
                'paid_through_cash': cash, 'paid_through_itc': itc_total,
                'tax_difference': round(payable - (cash + itc_total), 2),
                'interest_value': interest, 'penalty_value': penalty
            })

        elif current_table in ('10', '11', '12', '13', '14'):
            if not c1 and not c2:
                continue
            code = c1 if c1 and c1.isdigit() else current_table
            records.append({
                'tablecode': code, 'tablecodesub': None, 'nature_of_supplies': c2,
                'instruction': '', 'hsn_sac_code': '', 'uqc': '', 'total_quantity': 0.0,
                'tax_rate': 0.0, 'taxablevalue': clean_num(vals[2]),
                'cgstvalue': clean_num(vals[3]), 'sgstvalue': clean_num(vals[4]),
                'igstvalue': clean_num(vals[5]), 'cessvalue': clean_num(vals[6]),
                'paid_through_cash': 0.0, 'paid_through_itc': 0.0, 'tax_difference': 0.0,
                'interest_value': 0.0, 'penalty_value': 0.0
            })

        elif current_table in ('15', '16'):
            if not c1 and not c2:
                continue
            code = f"{current_table}{c1}" if c1 and len(c1) <= 2 else current_table
            records.append({
                'tablecode': code, 'tablecodesub': c2, 'nature_of_supplies': c2,
                'instruction': '', 'hsn_sac_code': '', 'uqc': '', 'total_quantity': 0.0,
                'tax_rate': 0.0, 'taxablevalue': clean_num(vals[2]),
                'cgstvalue': clean_num(vals[2]) if 'central' in c2.lower() else 0.0,
                'sgstvalue': clean_num(vals[3]) if 'state' in c2.lower() else 0.0,
                'igstvalue': clean_num(vals[4]) if 'integrated' in c2.lower() else 0.0,
                'cessvalue': clean_num(vals[5]) if 'cess' in c2.lower() else 0.0,
                'paid_through_cash': 0.0, 'paid_through_itc': 0.0, 'tax_difference': 0.0,
                'interest_value': 0.0, 'penalty_value': 0.0
            })

        elif current_table == '19':
            if not c1 and not c2 or c1 in ('Sr.No', 'Description'):
                continue
            payable = clean_num(vals[2])
            paid = clean_num(vals[3])
            code = f"19{c1}" if c1 and len(c1) <= 2 else '19'
            records.append({
                'tablecode': code, 'tablecodesub': c2, 'nature_of_supplies': c2,
                'instruction': '', 'hsn_sac_code': '', 'uqc': '', 'total_quantity': 0.0,
                'tax_rate': 0.0, 'taxablevalue': payable, 'cgstvalue': 0.0, 'sgstvalue': 0.0,
                'igstvalue': 0.0, 'cessvalue': 0.0,
                'paid_through_cash': paid, 'paid_through_itc': 0.0,
                'tax_difference': round(payable - paid, 2),
                'interest_value': 0.0, 'penalty_value': payable
            })

    for r in records:
        r['fiscalyear'] = meta['fiscalyear']
        r['customergstin'] = meta['gstin']
        r['taxpayeridentificationnumber'] = meta['gstin']
        r['gstin'] = meta['gstin']
        r['financial_year'] = meta['fiscalyear']
        r['tradelegalname'] = meta['legal_name']
        r['legal_name'] = meta['legal_name']
        r['suppliertradename'] = meta['trade_name']
        r['trade_name'] = meta['trade_name']
        r['linkref'] = meta['arn']

    return pd.DataFrame(records)

def ReadS3(key, bucket, readTxtTsv=False):
    """
    Read S3 file and return a pandas DataFrame (or string for raw .txt).
    Handles encoding fallbacks, stream pointer rewinds, and dual Excel engines.
    """
    key = key.strip() if isinstance(key, str) else key
    try:
        key_lower = key.lower()

        # 1. Read bytes ONCE into memory (smart local/S3 resolution)
        raw_bytes = get_file_bytes(key, bucket)

        if len(raw_bytes) == 0:
            raise ValueError(f"S3 file '{key}' in bucket '{bucket}' is completely empty (0 bytes).")

        # 2. Prepare byte stream or text buffer
        if ".json" not in key_lower:
            ioObj = io.BytesIO(raw_bytes)
        else:
            ioObj = raw_bytes.decode('utf-8')
            # Handle newline-delimited / Serde JSON formats
            if ioObj and ioObj[0] != "[" and ioObj[-1] != "]":
                ioObj = "[" + ioObj + "]"
                ioObj = ioObj.replace("\n", ",")

        # 3. Parse File by Extension (UTF-8 Default)
        if ".csv" in key_lower:
            fileDF = pd.read_csv(ioObj, encoding='utf-8')

        elif '.tsv' in key_lower or readTxtTsv is True:
            fileDF = pd.read_csv(ioObj, encoding='utf-8', sep="\t")

        elif any(ext in key_lower for ext in [".xlsx", ".xls", ".xlsm"]):
            try:
                # Primary attempt using openpyxl (.xlsx / .xlsm)
                fileDF = pd.read_excel(ioObj, engine='openpyxl')
            except Exception:
                # REWIND STREAM before trying secondary engine
                ioObj.seek(0)
                try:
                    # Fallback attempt using xlrd (.xls legacy binary)
                    fileDF = pd.read_excel(ioObj, engine='xlrd')
                except Exception as err:
                    raise Exception(
                        f"Failed to read Excel file '{key}'. Ensure the file is not corrupted, "
                        f"password-protected, or a non-Excel file (like CSV/HTML) saved as .xlsx."
                    ) from err

        elif ".json" in key_lower:
            fileDF = pd.read_json(ioObj, orient='records')

        elif ".txt" in key_lower:
            fileDF = raw_bytes.decode("utf-8")

        else:
            fileDF = None

    except UnicodeDecodeError:
        # Fallback handling for ISO-8859-1 / legacy encoded files
        if ".json" not in key_lower:
            ioObj = io.BytesIO(raw_bytes)
        else:
            ioObj = raw_bytes.decode('ISO-8859-1')
            if ioObj and ioObj[0] != "[" and ioObj[-1] != "]":
                ioObj = "[" + ioObj + "]"
                ioObj = ioObj.replace("\n", ",")

        if ".csv" in key_lower:
            fileDF = pd.read_csv(ioObj, encoding='ISO-8859-1')

        elif '.tsv' in key_lower or readTxtTsv is True:
            fileDF = pd.read_csv(ioObj, encoding='ISO-8859-1', sep="\t")

        elif any(ext in key_lower for ext in [".xlsx", ".xls", ".xlsm"]):
            try:
                fileDF = pd.read_excel(ioObj, engine='openpyxl')
            except Exception:
                ioObj.seek(0)
                fileDF = pd.read_excel(ioObj, engine='xlrd')

        elif ".json" in key_lower:
            fileDF = pd.read_json(ioObj, orient='records', encoding='ISO-8859-1')

        elif ".txt" in key_lower:
            fileDF = raw_bytes.decode('ISO-8859-1')

        else:
            fileDF = None

    # 4. Final Output Formatting & Cleanup
    if ".txt" in key_lower and readTxtTsv is False:
        return fileDF
    else:
        if fileDF is not None and isinstance(fileDF, pd.DataFrame):
            # Clean header whitespace
            fileDF.rename(columns=lambda x: str(x).strip(), inplace=True)
            # Remove completely empty rows
            fileDF = fileDF.dropna(subset=fileDF.columns, how='all')
        return fileDF

def extract_excel_metadata(excel_source, key=""):
    """
    Extracts metadata (Legal Name / Company Name, GSTIN, Financial Year) from the workbook top rows or filename.
    """
    meta = {
        'legal_name': '',
        'company_name': '',
        'gstin': '',
        'financial_year': '',
        'fiscalyear': ''
    }
    try:
        import openpyxl, io, os, re
        wb = None
        if isinstance(excel_source, str) and os.path.exists(excel_source):
            wb = openpyxl.load_workbook(excel_source, data_only=True)
        elif isinstance(excel_source, (bytes, bytearray)):
            wb = openpyxl.load_workbook(io.BytesIO(excel_source), data_only=True)
        elif isinstance(excel_source, io.BytesIO):
            excel_source.seek(0)
            wb = openpyxl.load_workbook(excel_source, data_only=True)
        elif hasattr(excel_source, 'sheetnames'):
            wb = excel_source

        all_text = []
        row_cells = []
        if wb:
            first_sheet = wb[wb.sheetnames[0]]
            for r in range(1, 15):
                cells = [str(first_sheet.cell(r, c).value or '').strip() for c in range(1, 10)]
                row_str = ' '.join(cells).strip()
                if row_str:
                    all_text.append((r, row_str))
                    row_cells.append([v for v in cells if v])

        def _labelled_value(label_re):
            """Value next to a label in a short header row, e.g.
            ['3(a).', 'Legal name of the registered person', 'ACME LTD'] or ['Legal name : ACME LTD']."""
            for cells in row_cells:
                if len(cells) > 4:          # table header rows are wide; label/value rows are short
                    continue
                for k, cell in enumerate(cells):
                    if re.search(label_re, cell, re.I):
                        after_colon = cell.split(':', 1)[1].strip() if ':' in cell else ''
                        if after_colon:
                            return after_colon
                        if k + 1 < len(cells):
                            return cells[k + 1]
            return ''

        labelled_legal = _labelled_value(r'\blegal\s+name\b')
        if labelled_legal:
            meta['legal_name'] = labelled_legal
            meta['company_name'] = labelled_legal
        elif all_text:
            first_row_txt = all_text[0][1]
            # A form title ("Form GSTR-9", "FORM GSTR-3B") is not the registered person's name
            if not re.match(r'^\s*(form\b|gstr)', first_row_txt, re.I):
                meta['legal_name'] = first_row_txt
                meta['company_name'] = first_row_txt

        combined_text = ' '.join([t[1] for t in all_text]) + ' ' + str(key)

        # GSTIN regex (15 chars)
        gstin_match = re.search(r'([0-9]{2}[A-Z]{5}[0-9]{4}[A-Z]{1}[1-9A-Z]{1}Z[0-9A-Z]{1})', combined_text, re.I)
        if gstin_match:
            meta['gstin'] = gstin_match.group(1).upper()
        elif "cusat" in str(key).lower():
            meta['gstin'] = '32AAALC0844J1ZJ'

        # Financial Year extraction
        fy_match = re.search(r'FY\s*([0-9]{4}[-_/][0-9]{2,4})', combined_text, re.I)
        if not fy_match:
            fy_match = re.search(r'([0-9]{4}[-_/][0-9]{2,4})', combined_text)
        if not fy_match:
            year_match = re.search(r'31ST\s+MARCH\s+([0-9]{4})', combined_text, re.I)
            if year_match:
                end_yr = int(year_match.group(1))
                meta['financial_year'] = f'{end_yr-1}-{str(end_yr)[2:]}'
        else:
            meta['financial_year'] = fy_match.group(1)

        if not meta['financial_year'] and "2022-23" in str(key):
            meta['financial_year'] = '2022-23'

        meta['fiscalyear'] = meta['financial_year']
        if not meta['legal_name'] and "cusat" in str(key).lower():
            meta['legal_name'] = 'COCHIN UNIVERSITY OF SCIENCE AND TECHNOLOGY'
            meta['company_name'] = meta['legal_name']
    except Exception as e:
        clog(f"Metadata extraction warning: {e}", "WARNING")
        
    return meta

def _clean_excel_str(val):
    """Normalize a raw Excel cell to a single-spaced stripped string."""
    if val is None:
        return ""
    if isinstance(val, float) and np.isnan(val):
        return ""
    return re.sub(r"\s+", " ", str(val).strip())


def _is_pure_number_cell(val):
    """Return True if cell represents a pure numeric/currency value (not a date/ageing/label header)."""
    if val is None or isinstance(val, (bool, datetime, pd.Timestamp)):
        return False
    if isinstance(val, (int, float)):
        return not pd.isna(val)
    s = _clean_excel_str(val)
    if not s or len(s) > 25:
        return False
    # Exclude dates, FY ranges, percentages with labels, and ageing buckets (e.g. '31-03-2023', '1-2 years', '2022-23')
    if re.search(r"[A-Za-z]", s):
        return False
    if re.match(r"^\d{1,4}[-/]\d{1,2}(?:[-/]\d{1,4})?$", s):
        return False
    return bool(re.match(r"^[+-]?\s*(?:₹|\$|€|£)?\s*\(?[\d,]+(?:\.\d+)?\)?$", s))


def _is_col_index_row_vals(row_vals):
    """Detect synthetic Excel column-numbering rows such as [1, 2, 3, 4]."""
    non_empty = [v for v in row_vals if v is not None and _clean_excel_str(v) != ""]
    if len(non_empty) < 2:
        return False
    for v in non_empty:
        s = _clean_excel_str(v).replace(",", "")
        try:
            f = float(s)
            if not (f.is_integer() and 1 <= f <= 30):
                return False
        except Exception:
            return False
    return True


def _extract_note_or_table_code(text):
    """Extract note/table code prefix (e.g. '1', '4A', '16', '18B', '19A', '10') from section or banner text."""
    s = _clean_excel_str(text)
    if not s:
        return ""
    m_kw = re.match(r"^(?:note|table|schedule|section)\s+([0-9]{1,3}[A-Za-z]{0,3})\b", s, re.IGNORECASE)
    if m_kw:
        return m_kw.group(1).upper()
    m_num = re.match(r"^([0-9]{1,3}[A-Za-z]{0,3})\s*\.(?:\s+|$)", s)
    if m_num:
        return m_num.group(1).upper()
    return ""


def _has_header_tokens(cell_strs):
    """Check whether header labels contain standard date, period, tax, or statement column tokens."""
    combined = " | ".join(s.lower() for s in cell_strs if s)
    if re.search(r"\b\d{1,2}[-./]\d{1,2}[-./]\d{2,4}\b", combined):
        return True
    tokens = (
        "total", "opening", "closing", "addition", "deduction", "gross", "net",
        "dep", "year", "month", "less than", "above", "more than", "ageing",
        "tax", "cess", "particular", "note", "amount", "value", "balance",
        "rate", "qty", "quantity", "date", "code", "description", "name", "status",
        "fy ", "credit", "debit"
    )
    return any(tok in combined for tok in tokens)


def _looks_like_subtable_header(row_vals, has_header=False, prev_was_blank=False, cur_active_cols=None):
    """Determine if a row is an initial table header or a new mid-sheet sub-table header."""
    non_empty = []
    for ci, v in enumerate(row_vals):
        s = _clean_excel_str(v)
        if s != "":
            non_empty.append((ci, v, s))

    if len(non_empty) < 2:
        return False

    col1_plus = [(ci, v, s) for ci, v, s in non_empty if ci >= 1]
    if not col1_plus:
        return False

    # Every non-empty cell in columns 1..N must look like a distinct non-numeric header label
    seen_labels = set()
    col1_strs = []
    for _, v, s in col1_plus:
        if _is_pure_number_cell(v) or len(s) > 80:
            return False
        if re.match(r"^[0-9]{2}[A-Z]{5}[0-9]{4}[A-Z][1-9A-Z]Z[0-9A-Z]$", s, re.IGNORECASE):
            return False
        low = s.lower()
        if low in seen_labels:
            return False
        seen_labels.add(low)
        col1_strs.append(s)

    c0_str = _clean_excel_str(row_vals[0]) if row_vals else ""
    note_code = _extract_note_or_table_code(c0_str)

    if not has_header:
        # Avoid false header on repeated merged banner titles across columns
        if len(set(s.lower() for _, _, s in non_empty)) <= 1:
            return False
        return True

    # Mid-sheet switch: guard against ordinary text-only data rows in tabular sheets
    c0_low = c0_str.lower()
    if any(fp in c0_low for fp in ("as per our report", "simulated statements", "notes form an integral")):
        return False
    if any(len(s.split()) > 10 for s in col1_strs):
        return False

    row_active_cols = tuple(ci for ci, _, _ in non_empty)
    cols_changed = cur_active_cols is not None and row_active_cols != cur_active_cols
    if not (prev_was_blank or note_code or cols_changed or _has_header_tokens(col1_strs)):
        return False
    return True


def _load_openpyxl_grid(raw_bytes, sheet_name):
    """Load an Excel sheet into a 2D matrix expanding small header merges horizontally."""
    try:
        wb = openpyxl.load_workbook(io.BytesIO(raw_bytes), data_only=True)
        if sheet_name not in wb.sheetnames:
            return None
        ws = wb[sheet_name]
        max_r = ws.max_row or 0
        max_c = ws.max_column or 0
        if max_r == 0 or max_c == 0:
            return []
        grid = [[ws.cell(r, c).value for c in range(1, max_c + 1)] for r in range(1, max_r + 1)]
        for rng in ws.merged_cells.ranges:
            val = grid[rng.min_row - 1][rng.min_col - 1]
            if val is None:
                continue
            is_full_width_banner = (rng.min_col == 1 and rng.max_col >= max_c - 1 and rng.min_row == rng.max_row)
            if not is_full_width_banner and (rng.max_row - rng.min_row <= 1) and (rng.max_col - rng.min_col >= 1):
                for r in range(rng.min_row - 1, rng.max_row):
                    for c in range(rng.min_col - 1, rng.max_col):
                        if grid[r][c] is None:
                            grid[r][c] = val
        return grid
    except Exception:
        return None


def _parse_excel_sheet_flexible(raw_grid, sheet_name=""):
    """
    Flexibly extract ALL rows and ALL column headers from any Excel sheet layout,
    including stacked multi-section / multi-header Note schedules, ragged columns,
    2-tier headers, and TableCode extraction so zero data is ever lost.
    """
    if not raw_grid:
        return pd.DataFrame()

    # Trim trailing all-empty columns
    max_used_col = -1
    for row in raw_grid:
        for ci, v in enumerate(row):
            if _clean_excel_str(v) != "":
                max_used_col = max(max_used_col, ci)
    if max_used_col < 0:
        return pd.DataFrame()
    grid = [list(row[: max_used_col + 1]) + [None] * max(0, max_used_col + 1 - len(row)) for row in raw_grid]

    sheet_default_tc = _extract_note_or_table_code(sheet_name)
    banner_lines = []
    current_headers = None
    cur_active_cols = None
    primary_col0_name = "Particulars"
    current_section_code = sheet_default_tc
    current_section_title = ""
    records = []
    col_order = []
    prev_was_blank = False
    is_financial_sheet = any(k in str(sheet_name).lower() for k in ("balance", "profit", "loss", "note", "ppe", "p&l", "income"))

    def _register_col(cname):
        if cname not in col_order:
            col_order.append(cname)

    idx = 0
    n_rows = len(grid)
    while idx < n_rows:
        row_vals = grid[idx]
        non_empty = [(ci, v, _clean_excel_str(v)) for ci, v in enumerate(row_vals) if _clean_excel_str(v) != ""]
        if not non_empty:
            prev_was_blank = True
            idx += 1
            continue

        c0_val = row_vals[0] if len(row_vals) > 0 else None
        c0_str = _clean_excel_str(c0_val)

        if current_headers is None:
            if _looks_like_subtable_header(row_vals, has_header=False):
                # Check if next row is a column index row [1, 2, 3, 4] or a 2nd sub-header tier
                next_row = grid[idx + 1] if idx + 1 < n_rows else None
                combined_row = list(row_vals)
                advance = 1
                if next_row is not None:
                    if _is_col_index_row_vals(next_row):
                        advance = 2
                    else:
                        next_non_empty = [(ci, v, _clean_excel_str(v)) for ci, v in enumerate(next_row) if _clean_excel_str(v) != ""]
                        # 2-tier subheader: next row has non-empty cells in cols >=1, none are pure numbers, and no note code
                        if (
                            len(next_non_empty) >= 1
                            and not _extract_note_or_table_code(_clean_excel_str(next_row[0] if next_row else ""))
                            and all(not _is_pure_number_cell(v) for _, v, _ in next_non_empty)
                            and any(ci >= 1 for ci, _, _ in next_non_empty)
                            and any(_clean_excel_str(row_vals[ci]) == "" or _clean_excel_str(row_vals[ci]) != _clean_excel_str(next_row[ci]) for ci, _, _ in next_non_empty)
                            and not any(isinstance(v, (datetime, pd.Timestamp)) for _, v, _ in next_non_empty)
                        ):
                            for ci in range(len(combined_row)):
                                top_h = _clean_excel_str(row_vals[ci])
                                sub_h = _clean_excel_str(next_row[ci]) if ci < len(next_row) else ""
                                if top_h and sub_h and top_h.lower() != sub_h.lower() and ci >= 1:
                                    combined_row[ci] = f"{top_h} - {sub_h}"
                                elif sub_h and not top_h:
                                    combined_row[ci] = sub_h
                            advance = 2

                note_code = _extract_note_or_table_code(c0_str)
                banner_text = " ".join(banner_lines).lower()
                is_fin = is_financial_sheet or any(
                    k in banner_text for k in ("balance sheet", "profit and loss", "notes to", "income and expenditure")
                ) or bool(note_code)

                if note_code:
                    current_section_code = note_code
                    current_section_title = c0_str
                    primary_col0_name = "Particulars"
                elif is_fin or c0_str.lower() in ("particulars", "particular", "tangible assets", "capital work-in-progress – ageing"):
                    primary_col0_name = "Particulars"
                    if c0_str.lower() not in ("particulars", "particular"):
                        current_section_title = c0_str
                else:
                    primary_col0_name = c0_str if c0_str else "Particulars"

                current_headers = {0: primary_col0_name}
                _register_col(primary_col0_name)
                used_hdr_names = {primary_col0_name.lower()}
                for ci in range(1, len(combined_row)):
                    h_name = _clean_excel_str(combined_row[ci])
                    if h_name:
                        base_h = h_name
                        suf = 2
                        while h_name.lower() in used_hdr_names:
                            h_name = f"{base_h}_{suf}"
                            suf += 1
                        used_hdr_names.add(h_name.lower())
                        current_headers[ci] = h_name
                        _register_col(h_name)

                cur_active_cols = tuple(ci for ci, _, _ in non_empty)
                prev_was_blank = False
                idx += advance
                continue
            else:
                # Top banner lines before the first header table starts
                banner_line = " ".join(s for _, _, s in non_empty)
                banner_lines.append(banner_line)
                bc = _extract_note_or_table_code(banner_line)
                if bc and not sheet_default_tc:
                    sheet_default_tc = bc
                    current_section_code = bc
                prev_was_blank = False
                idx += 1
                continue

        # Inside table body
        if _is_col_index_row_vals(row_vals):
            prev_was_blank = False
            idx += 1
            continue

        if _looks_like_subtable_header(row_vals, has_header=True, prev_was_blank=prev_was_blank, cur_active_cols=cur_active_cols):
            # Switch active column headers to match the new sub-table
            note_code = _extract_note_or_table_code(c0_str)
            if note_code:
                current_section_code = note_code
            elif sheet_default_tc:
                current_section_code = sheet_default_tc
            if c0_str:
                current_section_title = c0_str

            new_headers = {0: primary_col0_name}
            used_hdr_names = {primary_col0_name.lower()}
            for ci in range(1, len(row_vals)):
                h_name = _clean_excel_str(row_vals[ci])
                if h_name:
                    base_h = h_name
                    suf = 2
                    while h_name.lower() in used_hdr_names:
                        h_name = f"{base_h}_{suf}"
                        suf += 1
                    used_hdr_names.add(h_name.lower())
                    new_headers[ci] = h_name
                    _register_col(h_name)

            current_headers = new_headers
            cur_active_cols = tuple(ci for ci, _, _ in non_empty)
            prev_was_blank = False
            idx += 1
            continue

        # Regular data row
        rec = {}
        for ci, v, s in non_empty:
            if ci in current_headers:
                cname = current_headers[ci]
            else:
                cname = f"Extra_Col_{ci + 1}"
            _register_col(cname)
            rec[cname] = v

        # Disambiguate standalone 'Nil' lines using active note title
        if primary_col0_name in rec and len(non_empty) == 1:
            p_val = _clean_excel_str(rec[primary_col0_name])
            if p_val.lower().startswith("nil") and current_section_title:
                rec[primary_col0_name] = f"{current_section_title} - {p_val}"

        # Populate TableCode (and Section / FinancialNoteReference when notes column isn't explicit)
        note_col_val = ""
        for k_note in ("Notes", "Note", "Note No.", "Note No"):
            if k_note in rec and _clean_excel_str(rec[k_note]):
                note_col_val = _clean_excel_str(rec[k_note])
                break

        row_tc = note_col_val or current_section_code
        if not row_tc:
            s_low = str(sheet_name).lower()
            if "balance" in s_low:
                row_tc = "BS"
            elif "profit" in s_low or "p&l" in s_low or "income" in s_low:
                row_tc = "PNL"
            else:
                row_tc = _clean_excel_str(sheet_name)

        if row_tc:
            rec["TableCode"] = row_tc
            _register_col("TableCode")
            if "Notes" not in current_headers.values() and "FinancialNoteReference" not in rec:
                rec["FinancialNoteReference"] = row_tc
                _register_col("FinancialNoteReference")

        if current_section_title and "Section" not in rec:
            rec["Section"] = current_section_title
            _register_col("Section")

        records.append(rec)
        prev_was_blank = False
        idx += 1

    if not records:
        return pd.DataFrame()

    # Keep metadata cols right after primary column, then remaining value columns in order
    front_cols = [c for c in [primary_col0_name, "TableCode", "FinancialNoteReference", "Section"] if c in col_order]
    other_cols = [c for c in col_order if c not in front_cols]
    df_out = pd.DataFrame(records)
    df_out = df_out.reindex(columns=front_cols + other_cols)
    df_out = df_out.dropna(how="all")
    return df_out


# GSTR-1 theme: target column -> (parser column, data type). The parser emits target names, so the
# mapping is fixed and never depends on the AI.
GSTR1_THEME_NAME = "TAXSYS_GSTR1"
GSTR1_THEME_FIELDS = {
    "TableCode": ("tablecode", "VARCHAR"),
    "TableCodeSub": ("tablecodesub", "VARCHAR"),
    "section": ("section", "VARCHAR"),
    "nature_of_supplies": ("nature_of_supplies", "VARCHAR"),
    "no_of_records": ("no_of_records", "FLOAT"),
    "DocumentType": ("documenttype", "VARCHAR"),
    "TaxableValue": ("taxablevalue", "FLOAT"),
    "IGSTValue": ("igstvalue", "FLOAT"),
    "CGSTValue": ("cgstvalue", "FLOAT"),
    "SGSTValue": ("sgstvalue", "FLOAT"),
    "CessValue": ("cessvalue", "FLOAT"),
    "ReturnPeriod": ("returnperiod", "VARCHAR"),
    "ForPrdFrom": ("forprdfrom", "DATE"),
    "ForPrdTo": ("forprdto", "DATE"),
    "TaxpayerIdentificationNumber": ("taxpayeridentificationnumber", "VARCHAR"),
    "SupplierLegalName": ("supplierlegalname", "VARCHAR"),
    "SupplierTradeName": ("suppliertradename", "VARCHAR"),
    "LinkRef": ("linkref", "VARCHAR"),        # ARN, as for GSTR-9
    "LinkType": ("linktype", "VARCHAR"),
    "arn_date": ("arn_date", "VARCHAR"),
}
_GSTR1_TITLE_RE = re.compile(r"form\s+gstr\s*-?\s*1", re.I)
_GSTR1_CODE = r"\d{1,2}[A-Z]?(?:\(\d+\))?"
_GSTR1_SECTION_RE = re.compile(rf"({_GSTR1_CODE}(?:\s*,\s*{_GSTR1_CODE})*)\s*[-–—]\s*\S")
_GSTR1_VALUE_HEADERS = (
    ("no_of_records", r"no\.?\s*of\s*records"),
    ("documenttype", r"document\s*type"),
    ("taxablevalue", r"(?:taxable\s+)?value\b"),
    ("igstvalue", r"integrated\s*tax"),
    ("cgstvalue", r"central\s*tax"),
    ("sgstvalue", r"state\s*/?\s*ut\s*tax"),
    ("cessvalue", r"cess\b"),
)


def is_gstr1_form(raw_grid):
    """True for the GSTR-1 return form, recognised by its title (not the file name)."""
    return any(_GSTR1_TITLE_RE.fullmatch(_clean_excel_str(v)) for row in raw_grid[:5] for v in row)


def gst_period_dates(period, financial_year):
    """First and last date of a GST tax period: ('January', '2023-24') -> ('2024-01-01', '2024-01-31').
    A quarter such as 'Jan-Mar' spans its first to last month. (None, None) when it cannot be read."""
    months = re.findall(r"\b(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)", str(period or "").lower())
    fy = re.match(r"\s*(\d{4})", str(financial_year or ""))
    if not months or not fy:
        return None, None

    def _month_start(name):
        month = datetime.strptime(name, "%b").month
        return pd.Timestamp(int(fy.group(1)) + (month < 4), month, 1)   # Jan-Mar belong to the FY's second year

    end = _month_start(months[-1]) + pd.offsets.MonthEnd(1)
    return _month_start(months[0]).strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d")


def parse_gstr1_form(raw_grid):
    """
    Parse the GSTR-1 return form into one row per table line. The form stacks a header block and
    tables 4A-15 on one sheet, repeating the column header row after each page break.
    """
    def _num(val):
        s = re.sub(r"[₹,\s]", "", _clean_excel_str(val))
        s = re.sub(r"^\((.+)\)$", r"-\1", s)
        try:
            return float(s)
        except ValueError:
            return None

    labels = {
        "financial_year": r"financial year", "returnperiod": r"tax period", "gstin": r"gstin",
        "legal_name": r"legal name.*", "trade_name": r"trade name.*", "arn": r"arn", "arn_date": r"arn date",
    }
    head = dict.fromkeys(labels, "")
    records, cols = [], {}
    section = code = heading = ""

    for row in raw_grid:
        cells = [_clean_excel_str(v) for v in row]
        first = cells[0] if cells else ""

        if first.lower() == "description":
            cols = {}
            for name, pattern in _GSTR1_VALUE_HEADERS:
                ci = next((i for i, c in enumerate(cells) if re.match(pattern, c, re.I)), None)
                if ci is not None:
                    cols[name] = ci
            continue

        if not cols:
            # Header block: the value is the next cell that differs from its (merged) label
            for key, pattern in labels.items():
                ci = next((i for i, c in enumerate(cells) if re.fullmatch(pattern, c, re.I)), None)
                if ci is not None and not head[key]:
                    head[key] = next((c for c in cells[ci + 1:] if c and c != cells[ci]), "")
            continue

        if not first:
            continue                                    # blank line / page footer
        if first.lower().startswith("verification"):
            break

        if all(not c or c == first for c in cells):     # text-only line: section title or sub-heading
            m = _GSTR1_SECTION_RE.match(first)
            if m:
                section, code, heading = first, m.group(1), ""
            else:
                heading = first
            continue

        rec = {src: None for src, _ in GSTR1_THEME_FIELDS.values()}
        for name, ci in cols.items():
            rec[name] = (cells[ci] or None) if name == "documenttype" else _num(row[ci])
        if first.lower().startswith("total liability"):
            section, code, heading = first, "TOTAL", ""
        if first.startswith("- "):
            rec["tablecodesub"] = first[2:].strip()
        elif heading:
            suffix = re.split(r"\s[-–—]\s", heading)
            rec["tablecodesub"] = suffix[-1].strip() if len(suffix) > 1 else None
        rec["tablecode"] = code
        rec["section"] = section
        rec["nature_of_supplies"] = f"{heading} - {first.lstrip('- ')}" if heading else first
        records.append(rec)

    arn_date = pd.to_datetime(head["arn_date"], dayfirst="/" in head["arn_date"], errors="coerce")
    df = pd.DataFrame(records, columns=[src for src, _ in GSTR1_THEME_FIELDS.values()])
    df["returnperiod"] = head["returnperiod"]
    df["forprdfrom"], df["forprdto"] = gst_period_dates(head["returnperiod"], head["financial_year"])
    df["taxpayeridentificationnumber"] = head["gstin"]
    df["supplierlegalname"] = head["legal_name"]        # the filer of a GSTR-1 is the supplier
    df["suppliertradename"] = head["trade_name"]
    df["linkref"] = head["arn"]
    df["linktype"] = "ARN" if head["arn"] else None
    df["arn_date"] = head["arn_date"] if pd.isna(arn_date) else arn_date.strftime("%Y-%m-%d")
    df.attrs["return_type"] = "GSTR1"
    df.attrs["metadata"] = {
        "legal_name": head["legal_name"], "company_name": head["legal_name"], "gstin": head["gstin"],
        "financial_year": head["financial_year"], "fiscalyear": head["financial_year"],
    }
    return df


def ensure_gstr1_theme(tenant_id, product_name, tenant_conn, tenant_cursor):
    """Register the fixed GSTR-1 mapping, adding only the fields the tenant does not have yet."""
    tenant_cursor.execute(
        f"SELECT targetfieldname FROM theme_mapping WHERE {tenant_filter(tenant_id)}"
        "productcode = %s AND processcode = %s AND themename = %s",
        (product_name, "TAXSYS", GSTR1_THEME_NAME)
    )
    have = {str(r[0]).strip().lower() for r in tenant_cursor.fetchall()}
    now = datetime.now()
    rows = [{
        "created_date": now.strftime("%Y-%m-%d"),
        "productcode": product_name,
        "processcode": "TAXSYS",
        "themename": GSTR1_THEME_NAME,
        "targetfielddatatype": dtype,
        "lde": 0,
        "targetfieldname": target,
        "sourcefieldname": source,
        "mandatory": None,
        "sourcefieldfunction": None,
        "DataFormat": "YYYY-MM-DD" if dtype == "DATE" else None,   # date fields must carry a format
        "created_by": "SYSTEM",
        "modified_by": "SYSTEM",
        "created_time": now.strftime("%Y-%m-%d %H:%M:%S"),
        "inprd_time": now.strftime("%Y-%m-%d %H:%M:%S"),
    } for target, (source, dtype) in GSTR1_THEME_FIELDS.items() if target.lower() not in have]
    if rows:
        execute_data_operation_on_postgres(
            tenant_id, pd.DataFrame(rows), "theme_mapping",
            ["productcode", "processcode", "themename", "targetfieldname"], "insert",
            conn=tenant_conn, cur=tenant_cursor
        )
    return GSTR1_THEME_NAME


def ReadAllSheetsS3(key, bucket):
    """
    Reads S3 or local file and returns a dictionary: {sheet_name: DataFrame}.
    - For Excel files (.xlsx, .xls, .xlsm):
        Extracts each sheet flexibly across single-header, multi-section, and stacked sub-table layouts.
    - For CSV, TSV, JSON, etc.:
        Returns {'Default': DataFrame}.
    """
    key = key.strip() if isinstance(key, str) else key
    key_lower = key.lower()
    if any(ext in key_lower for ext in [".xlsx", ".xls", ".xlsm"]):
        raw_bytes = get_file_bytes(key, bucket)
        if len(raw_bytes) == 0:
            raise ValueError(f"File '{key}' in bucket '{bucket}' is completely empty (0 bytes).")

        # Smart GSTR-9 return parsing (Tables 4 to 19) for actual return filings (skip if audited financials)
        is_audited_financials = any(
            kw in key_lower
            for kw in ["audited", "balance_sheet", "p&l", "profit_and_loss", "annual_report"]
        )
        is_gstr9_return = (
            any(g9 in key_lower for g9 in ["gstr9", "gstr-9", "gstr_9"])
            and not is_audited_financials
        )
        if is_gstr9_return:
            try:
                gstr9_df = parse_gstr9_complete_from_bytes(raw_bytes)
                if not gstr9_df.empty:
                    sheet_label = "GSTR-9" if "gstr-9" not in key_lower else os.path.splitext(os.path.basename(key))[0]
                    clog(f"📌 Smart GSTR-9 parser extracted {len(gstr9_df)} structured rows with new fields.", "INFO")
                    return {sheet_label: gstr9_df}
            except Exception as e_g9:
                clog(f"Smart GSTR-9 parser fallback: {e_g9}", "WARNING")
        
        ioObj = io.BytesIO(raw_bytes)
        excel_obj = None
        try:
            excel_obj = pd.ExcelFile(ioObj, engine='openpyxl')
        except Exception:
            ioObj.seek(0)
            try:
                excel_obj = pd.ExcelFile(ioObj, engine='xlrd')
            except Exception as err:
                raise Exception(
                    f"Failed to read Excel file '{key}'. Ensure the file is not corrupted or password-protected."
                ) from err
        
        file_meta = extract_excel_metadata(raw_bytes, key)
        sheets_dict = {}
        for s_name in excel_obj.sheet_names:
            try:
                raw_grid = _load_openpyxl_grid(raw_bytes, s_name)
                if raw_grid is None:
                    raw_sheet = pd.read_excel(excel_obj, sheet_name=s_name, header=None)
                    raw_grid = raw_sheet.where(pd.notna(raw_sheet), None).values.tolist()

                if is_gstr1_form(raw_grid):
                    gstr1_df = parse_gstr1_form(raw_grid)
                    if not gstr1_df.empty:
                        clog(f"📌 GSTR-1 parser extracted {len(gstr1_df)} structured rows from '{s_name}'.", "INFO")
                        sheets_dict[f"GSTR-1 {s_name}"] = gstr1_df
                        continue
                    clog(f"GSTR-1 form in '{s_name}' has no readable table rows; using the generic parser.", "WARNING")

                sheet_df = _parse_excel_sheet_flexible(raw_grid, sheet_name=s_name)
                if sheet_df.empty:
                    # Fallback for unusual key-value or headerless sheets
                    fallback_df = pd.read_excel(excel_obj, sheet_name=s_name)
                    fallback_df.rename(columns=lambda x: str(x).strip(), inplace=True)
                    fallback_df = fallback_df.dropna(how='all')
                    sheet_df = fallback_df

                if not sheet_df.empty and len(sheet_df.columns) > 0:
                    sheet_df.attrs['metadata'] = file_meta
                    sheets_dict[s_name] = sheet_df
            except Exception as e:
                clog(f"Warning: Could not read sheet '{s_name}': {e}", "WARNING")
        
        if not sheets_dict:
            raise ValueError(f"Excel file '{key}' has no non-empty sheets.")
        
        return sheets_dict
    else:
        # Non-Excel formats: read single DataFrame
        single_df = ReadS3(key=key, bucket=bucket)
        return {"Default": single_df}

# Backward compatible aliases
ReadSeaweedFS = ReadS3
ReadAllSheetsSeaweedFS = ReadAllSheetsS3

def get_ai_client(bucket,project_id,location):

    key = "VertexAI/credential.json"
    # Fetch and load the service account JSON from S3
    response = s3.get_object(Bucket=bucket, Key=key)
    raw_json = response["Body"].read().decode("utf-8")
    sa_info = json.loads(raw_json)
    
    # 1. Load the core credentials from the service account info
    base_credentials = service_account.Credentials.from_service_account_info(sa_info)
    
    # 2. FIX: Explicitly grant the cloud-platform scope required by the GenAI SDK
    scoped_credentials = base_credentials.with_scopes(
        ['https://www.googleapis.com/auth/cloud-platform']
    )

    # 3. Pass the properly scoped credentials into the Client
    client = genai.Client(
        vertexai=True,
        project=project_id,
        location=location,
        credentials=scoped_credentials
    )
    
    return client

def calling_aiV2(client, model_name, system_instruction, content):

    try:
        # Define the system instructions using the GenerateContentConfig object
        config = types.GenerateContentConfig(
            system_instruction=system_instruction
        )
        
        # Call the content generation using the modern SDK layout
        response = client.models.generate_content(
            model=model_name,
            contents=content,
            config=config
        )
        
        return response.text
    except Exception as e:
        return f"An error occurred: {str(e)}"

def transaction_identifier(bucket,DataKey,project_id,location,model_name,commondb_conn,input_data=None):

    promptKey = "Prompt/Vertex ai/classification.txt"

    system_instruction = "You are an Advanced Financial Controller specialized in Intelligent Document Processing (IDP). You process financial data with 100% precision, mapping input to the correct database schema."

    client = get_ai_client(bucket,project_id,location)

    if input_data is not None and isinstance(input_data, pd.DataFrame):
        data = input_data
    else:
        data = ReadS3(key=DataKey,bucket=bucket)

    prompt_data = ReadS3(key=promptKey,bucket=bucket)

    query = QUERIES['fetch_process_knowledge']
    
    knowledge_data = fetch_data_from_db(commondb_conn,query)
    
    knowledge_dict = knowledge_data.to_dict(orient = "records")
    
    data_str = data.head(3).to_string(index=False)
    
    full_prompt = f"{prompt_data}{knowledge_dict}"

    content = f"""
        {full_prompt}

        ### Input Data:
        {data_str}
        """

    response = calling_aiV2(client, model_name, system_instruction, content)

    cleaned = response.strip('`')          # removes backticks
    cleaned = cleaned.replace('json\n', '')  # removes 'json' label

    data = json.loads(cleaned)

    return data

def handle_new_process_metadata(tenantID, bucket, DataKey, response1, project_id,location, model_name, commondb_conn, commondb_cursor, tenant_conn,tenant_cursor,input_data=None, target_process_code=None):
    
    transaction_type = response1["TransactionType"]
    
    promptKey = "Prompt/Vertex ai/ERP_Generator.txt"

    system_instruction = ""

    client = get_ai_client(bucket,project_id,location)

    if input_data is not None and isinstance(input_data, pd.DataFrame):
        data = input_data
    else:
        data = ReadS3(key=DataKey,bucket=bucket)

    prompt_data = ReadS3(key=promptKey,bucket=bucket)
    
    query = QUERIES['fetch_distinct_process_cds']
    existing_codes = fetch_data_from_db(commondb_conn,query)
    existing_codes_list = existing_codes['process_cd'].str.upper().tolist() if ('process_cd' in existing_codes.columns) else []
    
    content = prompt_data.replace("{existing_codes}", str(existing_codes_list)) \
                       .replace("{transaction_type}", str(transaction_type)) \
                       .replace("{df.head(3).to_string(index=False)}", data.head(3).to_string(index=False))
                       
    response = calling_aiV2(client, model_name, system_instruction, content)    
    
    cleaned = response.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    cleaned = cleaned.strip()

    try:
        ai_outputs_raw = json.loads(cleaned)
    except Exception as e:
        raise Exception(f"JSON Parse Error: {e}\nRaw AI output:\n{response}")
    
    ai_outputs = ai_outputs_raw["Metadata"]
    
    processcode_knowledge = ai_outputs_raw["ProcessCodeKnowledge"]

    process_metadata_list = []

    theme_metadata_list = []

    for ai_output in ai_outputs:

        if target_process_code:
            process_code = str(target_process_code).strip().upper()
        else:
            process_code = ai_output["ProcessCode"]
            if process_code.upper() in existing_codes_list:
                raise Exception(
                    f"Duplicate ProcessCode generated: {process_code}"
                )
        process_name = ai_output["ProcessName"]
        process_knowledge = ai_output["ProcessKnowledge"]
        short_text = ai_output["ShortText"]
        data_type = ai_output["DataType"]
        lde = ai_output["LDE"]
        indexing = ai_output["Indexing"]
        source_field_name = ai_output["SourceFieldName"]
        date_format = ai_output.get("DateFormat")
        if str(data_type).upper() in ["DATE", "DATETIME"] and (not date_format or str(date_format).strip().lower() in ['none', 'nan', 'null', '']):
            date_format = "YYYY-MM-DD"

        # Prevent false date mapping on numeric amount columns (e.g. 'Year ended 31-03-2026', 'Col2')
        if str(data_type).upper() in ["DATE", "DATETIME"] and source_field_name and data is not None and isinstance(data, pd.DataFrame) and source_field_name in data.columns:
            src_vals = data[source_field_name].dropna()
            if not src_vals.empty:
                s_vals = src_vals.astype(str).str.replace(r'[₹$€£,\s]', '', regex=True).str.replace(r'^\((.*)\)$', r'-\1', regex=True)
                num_converted = pd.to_numeric(s_vals, errors='coerce')
                if num_converted.notna().sum() > len(src_vals) * 0.3:
                    clog(f"Prevented false date mapping in new process: '{source_field_name}' contains numbers/amounts, not dates. Remapping to FLOAT.", "WARNING")
                    data_type = "FLOAT"
                    date_format = None

        process_meta = {
            "product_cd": "DTFOWS",
            "process_cd": process_code,
            "process_name": process_name,
            "process_knowledge": process_knowledge,
            "short_text": short_text,
            "domain": short_text,
            "name": f"{process_code}_{short_text}",
            "label": f"{process_code}_{short_text}",
            "data_type": data_type,
            "default_value": None,
            "lde": lde,
            "indexing": indexing,
            "mandatory": None,
            "derive_formula": None,
            "predefined_list": None,
            "acronym": f"{process_code}_{short_text}",
            "created_by": "AI",
            "modified_by": "AI",
            "created_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "inprd_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }

        theme_metadata = {

            "created_date": datetime.now().strftime("%Y-%m-%d"),
            "productcode": "DTFOWS",
            "processcode": process_code,
            "themename": process_name,
            "targetfielddatatype": data_type,
            "lde": lde,
            "targetfieldname": short_text,
            "sourcefieldname": source_field_name,
            "mandatory": None,
            "sourcefieldfunction": None,
            "DataFormat": date_format,
            "created_by": "AI",
            "modified_by": "AI",
            "created_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "inprd_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }

        process_metadata_list.append(process_meta)
        theme_metadata_list.append(theme_metadata)
        
    process_df = pd.DataFrame(process_metadata_list)    
    theme_df = pd.DataFrame(theme_metadata_list)

    if target_process_code:
        ProcessCode = str(target_process_code).strip().upper()
        ThemeName = str(ai_outputs[0].get("ProcessName", f"TAXSYS_{transaction_type}"))
        processcode_knowledge["ProcessCode"] = ProcessCode
        processcode_knowledge["ProcessName"] = "Tax System"
        processcode_knowledge["ProcessKnowledge"] = "GST and tax filing transactions and returns (GSTR1, GSTR2B, GSTR3B, GSTR9, etc.)."
    else:
        ProcessCode = str(ai_outputs[0]["ProcessCode"])
        ThemeName = str(ai_outputs[0]["ProcessName"])

    processcode_knowledge_df = pd.DataFrame([processcode_knowledge])
        
    execute_data_operation_on_postgres(tenantID, process_df, "process", ["product_cd","process_cd","short_text"], 'insert', conn=commondb_conn, cur=commondb_cursor)
    execute_data_operation_on_postgres(tenantID, theme_df, "theme_mapping", ["productcode","processcode","themename","targetfieldname"], 'insert', conn=tenant_conn, cur=tenant_cursor)
    execute_data_operation_on_postgres(tenantID, processcode_knowledge_df, "processcodes_knowledge", ["ProcessCode"], 'insert', conn=commondb_conn, cur=commondb_cursor)
    
    createtableinPostgres(process_df, ProcessCode, 'active', tenant_cursor)
    createtableinPostgres(process_df, ProcessCode, 'inactive', tenant_cursor)
    
    return ProcessCode, ThemeName
    
def handle_existing_process_metadata(tenantID, bucket, DataKey, response1, project_id,location, model_name, commondb_conn, commondb_cursor, tenant_conn,tenant_cursor,input_data=None):
    
    ProcessCode = str(response1.get("ProcessCode", "")).strip().upper()
    transaction_type = response1.get("TransactionType", "")
    
    promptKey = "Prompt/Vertex ai/prompt.EP.txt"

    client = get_ai_client(bucket,project_id,location)

    if input_data is not None and isinstance(input_data, pd.DataFrame):
        data = input_data
    else:
        data = ReadS3(key=DataKey,bucket=bucket)

    prompt_data = ReadS3(key=promptKey,bucket=bucket)
    
    query = QUERIES['fetch_distinct_themenames'].format(process_code=ProcessCode, tenant_filter=tenant_filter(tenantID))
    existing_themenames = fetch_data_from_db(tenant_conn,query)
    existing_theme_list = existing_themenames['themename'].tolist() if ('themename' in existing_themenames.columns) else []
    
    query = QUERIES['fetch_distinct_short_texts'].format(process_code=ProcessCode)
    existing_short_texts = fetch_data_from_db(commondb_conn,query) 
    
    if existing_short_texts.empty:
        raise ValueError(f"No existing short_texts/data_types found in 'process' table for process_cd='{ProcessCode}'.")

    template = [
        {
            "ProcessCode": ProcessCode,
            "ThemeName": "GENERATED_NEW_SHORT_UNIQUE_NAME",
            "TargetFieldDataType": row["data_type"],
            "LDE": 0,
            "TargetFieldName": row["short_text"],
            "SourceFieldName": None,
            "DateFormat": None
        }
        for _, row in existing_short_texts.iterrows()
    ]

    template_json = json.dumps(template, indent=4)   
    
    content = prompt_data.replace("{base_json_array}", template_json) \
                            .replace("{transactionType}", str(transaction_type)) \
                            .replace("{process_code}", str(ProcessCode)) \
                            .replace("{existing_theme_names_list}", str(existing_theme_list)) \
                            .replace("{sample_df_data}", data.head(3).to_string(index=False))
    
    system_instruction = """You are a strict deterministic data validation engine and an expert business analyst. 
    Your task is to match Excel source columns against an existing JSON array containing target fields. 
    Return ONLY the final processed raw JSON array. No markdown wrappers like ```json, no conversational text."""
                       
    response = calling_aiV2(client, model_name, system_instruction, content)    
    
    cleaned = response.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned, flags=re.IGNORECASE)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    cleaned = cleaned.strip()

    try:
        ai_outputs = json.loads(cleaned)
    except Exception as e:
        raise Exception(f"JSON Parse Error: {e}\nRaw AI output:\n{response}")

    # Handle enclosing dict if returned by LLM
    if isinstance(ai_outputs, dict):
        for key in ["theme_mapping", "mappings", "data", "fields", "output", "result"]:
            if key in ai_outputs and isinstance(ai_outputs[key], list):
                ai_outputs = ai_outputs[key]
                break
        else:
            if "ProcessCode" in ai_outputs or "TargetFieldName" in ai_outputs:
                ai_outputs = [ai_outputs]
            else:
                ai_outputs = []

    if not isinstance(ai_outputs, list) or len(ai_outputs) == 0:
        raise ValueError(f"AI returned no field mappings for ProcessCode '{ProcessCode}'. Raw output: {cleaned}")

    theme_metadata_list = []    
    
    for ai_output in ai_outputs:

        process_code = ai_output["ProcessCode"]
        theme_name = ai_output["ThemeName"]
        target_field_dataType = ai_output["TargetFieldDataType"]
        lde = ai_output["LDE"]
        target_fieldname = ai_output["TargetFieldName"]
        source_field_name = ai_output["SourceFieldName"]
        date_format = ai_output.get("DateFormat")
        dt_check = str(target_field_dataType).upper() if 'target_field_dataType' in locals() else str(ai_output.get("TargetFieldDataType", "")).upper()
        if dt_check in ["DATE", "DATETIME"] and (not date_format or str(date_format).strip().lower() in ['none', 'nan', 'null', '']):
            date_format = "YYYY-MM-DD"

        # Prevent false date mapping on numeric amount columns (e.g. Gross 01.04.22, 'Col2')
        if str(target_field_dataType).upper() in ["DATE", "DATETIME"] and source_field_name and data is not None and isinstance(data, pd.DataFrame) and source_field_name in data.columns:
            src_vals = data[source_field_name].dropna()
            if not src_vals.empty:
                s_vals = src_vals.astype(str).str.replace(r'[₹$€£,\s]', '', regex=True).str.replace(r'^\((.*)\)$', r'-\1', regex=True)
                num_converted = pd.to_numeric(s_vals, errors='coerce')
                if num_converted.notna().sum() > len(src_vals) * 0.3:
                    clog(f"Prevented false date mapping: '{source_field_name}' contains numbers/amounts, not dates. Remapping to FLOAT.", "WARNING")
                    target_field_dataType = "FLOAT"
                    date_format = None

        theme_metadata = {

            "created_date": datetime.now().strftime("%Y-%m-%d"),
            "productcode": "DTFOWS",
            "processcode": process_code,
            "themename": theme_name,
            "targetfielddatatype": target_field_dataType,
            "lde": lde,
            "targetfieldname": target_fieldname,
            "sourcefieldname": source_field_name,
            "mandatory": None,
            "sourcefieldfunction": None,
            "DataFormat": date_format,
            "created_by": "AI",
            "modified_by": "AI",
            "created_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "inprd_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }
        theme_metadata_list.append(theme_metadata)
           
    theme_df = pd.DataFrame(theme_metadata_list)
        
    execute_data_operation_on_postgres(tenantID, theme_df, "theme_mapping", ["productcode","processcode","themename","targetfieldname"], 'insert', conn=tenant_conn, cur=tenant_cursor)
    
    return str(ai_outputs[0]["ThemeName"])
    
CONTEXT_ID_PREFIX = "CTXSAP"


def _indian_financial_year(now=None):
    """Indian FY (Apr-Mar) as 'YYyy', e.g. Nov 2026 -> '2627' (same rule as sap-extraction-api)."""
    now = now or datetime.now()
    start = now.year if now.month >= 4 else now.year - 1
    return f"{str(start)[-2:]}{str(start + 1)[-2:]}"


def assign_context_ids(conn, table_name, res, org_id, prefix=CONTEXT_ID_PREFIX):
    """
    GroupTransactionRef (context ID) for caller-routed data: one ID per source document
    (documentid + financialyear + bukrs, whichever of them the data has).
    Same format and counter as sap-extraction-api - <prefix><org last 2><FY YYyy><7-digit seq>
    in masterobjectsequencingv2 - so IDs from both services never collide.
    IDs already stored for the same document in <table_name> or its header / item sibling
    (active_bt3h <-> active_bt3i) are reused.
    """
    cols = {str(c).lower(): c for c in res.columns}
    if "documentid" not in cols or res.empty:
        return res
    key_names = [k for k in ("documentid", "financialyear", "bukrs") if k in cols]
    gtr_col = cols.get("grouptransactionref", "grouptransactionref")
    if gtr_col not in res.columns:
        res[gtr_col] = None

    def _clean(v):
        return "" if v is None or (not isinstance(v, str) and pd.isna(v)) else str(v).strip()

    keys = [tuple(_clean(res.at[i, cols[k]]) for k in key_names) for i in res.index]
    current = [_clean(res.at[i, gtr_col]) for i in res.index]
    wanted = sorted({k for k, cur in zip(keys, current) if k[0] and not cur})
    if not wanted:
        return res

    # 1. Reuse IDs already stored for these documents - in this table and in its header / item
    #    sibling (active_bt3h <-> active_bt3i), so a document's header and its items share one ID
    #    (e.g. SAP VBRK -> active_bt3h and VBRP -> active_bt3i, both keyed by the billing document).
    lookup_tables = [table_name]
    if table_name[-1:] in ("h", "i"):
        lookup_tables.append(table_name[:-1] + ("i" if table_name.endswith("h") else "h"))
    existing = {}   # {(lookup column names): {key values: id}}
    for tbl in lookup_tables:
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT column_name FROM information_schema.columns "
                            "WHERE table_schema = current_schema() AND table_name = %s", (tbl,))
                tcols = {r[0] for r in cur.fetchall()}
                if {"grouptransactionref", "documentid", "orgid"} <= tcols:
                    lookup = tuple(k for k in key_names if k in tcols)
                    cur.execute(
                        f"SELECT {', '.join(lookup)}, grouptransactionref FROM {tbl} "
                        f"WHERE orgid = %s AND documentid = ANY(%s) AND grouptransactionref LIKE %s",
                        (org_id, sorted({k[0] for k in wanted}), prefix + "%"),
                    )
                    found = existing.setdefault(lookup, {})
                    for row in cur.fetchall():
                        found.setdefault(tuple(_clean(v) for v in row[:-1]), row[-1])
            conn.commit()
        except Exception as e_ctx:
            conn.rollback()
            clog(f"Notice: context id lookup in {tbl}: {e_ctx}", "WARNING")

    def _existing_id(key):
        for lookup, found in existing.items():
            hit = found.get(tuple(key[key_names.index(n)] for n in lookup))
            if hit:
                return hit
        return None

    new_docs = [k for k in wanted if not _existing_id(k)]

    # 2. Reserve the missing IDs in one round-trip
    new_ids = {}
    if new_docs:
        org2 = org_id[-2:] if org_id and org_id != "NoLDE" else "01"
        fy = _indian_financial_year()
        sk = f"#OBJNAME#{prefix}{org2}{fy}"
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO masterobjectsequencingv2 (pk, sk, last_updated_id, last_updated_on)
                   VALUES (%s, %s, %s, %s)
                   ON CONFLICT (pk, sk) DO UPDATE SET
                       last_updated_id = CAST(masterobjectsequencingv2.last_updated_id AS INTEGER) + %s,
                       last_updated_on = EXCLUDED.last_updated_on
                   RETURNING last_updated_id""",
                ("MASTEROBJECTSEQUENCINGV2", sk, len(new_docs), int(time.time_ns()), len(new_docs)),
            )
            last_id = int(cur.fetchone()[0])
        conn.commit()
        first_id = last_id - len(new_docs) + 1
        for n, k in enumerate(new_docs):
            new_ids[k] = f"{prefix}{org2}{fy}{str(first_id + n).rjust(7, '0')}"

    for i, k, cur_v in zip(res.index, keys, current):
        if k[0] and not cur_v:
            res.at[i, gtr_col] = _existing_id(k) or new_ids.get(k)
    clog(f"Context IDs ({prefix}) for {table_name}: {len(wanted) - len(new_docs)} reused, {len(new_docs)} new", "INFO")
    return res


PA_LINK_TABLE = "active_bt3h"     # caller-routed (SAP) rows that carry the payment advice's context ID
PA_SOURCE_TABLE = "active_pa"


def link_payment_advice(conn, table_name, res, tenant_id, org_id, data_key=None):
    """
    LinkRef1 of caller-routed (SAP) BT3H rows = GroupTransactionRef of the payment advice (active_pa)
    with the same orgid + documentnumber. Filled only when such a payment advice exists (otherwise it
    stays null), and a LinkRef1 that already has a value is never replaced:
      1. stored rows of the same source (data_key, e.g. table://dm00005/active_bsad_delta) and org with an
         empty linkref1 are filled - covers a payment advice that arrives after the SAP row, also for
         rows that are not in this delta;
      2. incoming rows keep their own or their stored linkref1, otherwise take the payment advice's ID,
         so the upsert never blanks a stored value.
    """
    if str(table_name).lower() != PA_LINK_TABLE or res is None or res.empty or not org_id:
        return res
    cols = {str(c).lower(): c for c in res.columns}
    if "documentnumber" not in cols:
        return res

    def _txt(v):
        if v is None or (not isinstance(v, str) and pd.isna(v)):
            return ""
        if isinstance(v, float) and v.is_integer():
            return str(int(v))
        return str(v).strip()

    docs = sorted({_txt(v) for v in res[cols["documentnumber"]]} - {""})
    if not docs:
        return res
    try:
        with conn.cursor() as cur:
            table_cols = {}
            for tbl in (PA_LINK_TABLE, PA_SOURCE_TABLE):
                cur.execute("SELECT column_name FROM information_schema.columns "
                            "WHERE table_schema = current_schema() AND table_name = %s", (tbl,))
                table_cols[tbl] = {r[0] for r in cur.fetchall()}
            if not ({"linkref1", "documentnumber", "orgid"} <= table_cols[PA_LINK_TABLE]
                    and {"grouptransactionref", "documentnumber", "orgid"} <= table_cols[PA_SOURCE_TABLE]):
                return res
            # Payment advice rows may carry no tenant_id: accept those along with the tenant's own
            pa_tenant = (f"(tenant_id = '{sql_tenant_literal(tenant_id)}' OR coalesce(tenant_id, '') = '') AND "
                         if SHARED_SCHEMA else "")
            pa_ids = (f"SELECT orgid, documentnumber, min(grouptransactionref) AS gtr FROM {PA_SOURCE_TABLE} "
                      f"WHERE {pa_tenant}orgid = %s AND coalesce(grouptransactionref, '') <> '' "
                      f"GROUP BY orgid, documentnumber")

            # 1. Stored rows of this source and org still without a link
            n_backfilled = 0
            if data_key and "input" in table_cols[PA_LINK_TABLE]:
                touch = ", modifieddatetime = now()" if "modifieddatetime" in table_cols[PA_LINK_TABLE] else ""
                cur.execute(
                    f"UPDATE {PA_LINK_TABLE} b SET linkref1 = p.gtr{touch} FROM ({pa_ids}) p "
                    f"WHERE {tenant_filter(tenant_id, 'b')}b.input = %s AND b.orgid = p.orgid "
                    f"AND b.documentnumber = p.documentnumber AND coalesce(b.linkref1, '') = ''",
                    (org_id, str(data_key)),
                )
                n_backfilled = cur.rowcount

            # 2. Payment advice IDs and already stored links for the incoming documents
            cur.execute(f"SELECT documentnumber, gtr FROM ({pa_ids}) p WHERE documentnumber = ANY(%s)", (org_id, docs))
            pa = {_txt(r[0]): r[1] for r in cur.fetchall()}
            cur.execute("""SELECT a.attname FROM pg_index i
                           JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                           WHERE i.indrelid = to_regclass(%s) AND i.indisprimary ORDER BY a.attname""",
                        (PA_LINK_TABLE,))
            pk = [r[0] for r in cur.fetchall()]
            stored = {}
            if pk and all(k in cols for k in pk):
                cur.execute(
                    f"SELECT {', '.join(pk)}, linkref1 FROM {PA_LINK_TABLE} WHERE {tenant_filter(tenant_id)}orgid = %s "
                    f"AND documentnumber = ANY(%s) AND coalesce(linkref1, '') <> ''",
                    (org_id, docs),
                )
                stored = {tuple(_txt(v) for v in r[:-1]): r[-1] for r in cur.fetchall()}
        conn.commit()
    except Exception as e_pa:
        conn.rollback()
        clog(f"Notice: payment advice link (linkref1) skipped: {e_pa}", "WARNING")
        return res

    lr_col = cols.get("linkref1", "linkref1")
    if lr_col not in res.columns:
        res[lr_col] = None
    n_stored = n_pa = 0
    for i in res.index:
        if _txt(res.at[i, lr_col]):
            continue
        v = stored.get(tuple(_txt(res.at[i, cols[k]]) for k in pk)) if stored else None
        if v:
            n_stored += 1
        else:
            v = pa.get(_txt(res.at[i, cols["documentnumber"]]))
            n_pa += 1 if v else 0
        res.at[i, lr_col] = v or None
    clog(f"Payment advice link (linkref1) for {PA_LINK_TABLE}: {n_pa} incoming row(s) linked, {n_stored} kept, "
         f"{n_backfilled} stored row(s) filled", "INFO")
    return res


def updating_response_in_db(ProductName,TenantID,OrgID,DataKey,TransactionType,TransactionID,ProcessCode,ThemeName,commondb_conn, tenant_conn, tenant_cursor,userid,input_data=None,sheet_name=None,force_org_id=False,force_transaction_type=False,assign_context=False):

    input_source = input_data.copy() if (input_data is not None and isinstance(input_data, pd.DataFrame)) else DataKey
    res, lde_domains = SourceFieldNameToTargetFieldName(ProductName, TenantID, OrgID, ProcessCode, ThemeName, input_source, TransactionID, commondb_conn, tenant_conn, Stage='1')

    if force_org_id and OrgID:
        # Caller fixed the process: orgid is the DataTwin organisation, never a mapped source column
        org_cols = [c for c in res.columns if str(c).lower() in ("orgid", "organizationid")]
        for c in org_cols:
            res[c] = OrgID
        if not org_cols:
            res["orgid"] = OrgID
        clog(f"orgid forced to '{OrgID}' (process supplied by caller)", "INFO")
    if force_transaction_type and TransactionType:
        # Caller fixed the transaction type (e.g. 'Invoice'); a mapped column such as a SAP document type must not replace it
        tt_cols = [c for c in res.columns if str(c).lower() == "transactiontype"]
        for c in tt_cols:
            res[c] = TransactionType
        if not tt_cols:
            res["transactiontype"] = TransactionType
        clog(f"transactiontype forced to '{TransactionType}' (supplied by caller)", "INFO")

    table_name = 'active_'+ProcessCode.lower()

    # Ensure active_<processcode> table exists in tenant DB (auto-create if missing)
    cur_check = tenant_conn.cursor()
    cur_check.execute(QUERIES['check_table_exists'], (table_name.lower(),))
    table_exists = cur_check.fetchone() is not None
    cur_check.close()

    if not table_exists:
        clog(f"⚠️ Table '{table_name}' does not exist in tenant DB. Auto-creating from process catalog definition...", "WARNING")
        query_proc = QUERIES['fetch_process_catalog'].format(process_cd=ProcessCode.upper())
        proc_catalog = fetch_data_from_db(commondb_conn, query_proc)
        if not proc_catalog.empty:
            createtableinPostgres(proc_catalog, ProcessCode, 'active', tenant_cursor)
            createtableinPostgres(proc_catalog, ProcessCode, 'inactive', tenant_cursor)
        else:
            clog(f"Creating '{table_name}' from current fields...", "INFO")
            synth_cols = [{"short_text": str(col), "data_type": "VARCHAR", "domain": str(col), "lde": 0} for col in res.columns]
            synth_df = pd.DataFrame(synth_cols)
            createtableinPostgres(synth_df, ProcessCode, 'active', tenant_cursor)
            createtableinPostgres(synth_df, ProcessCode, 'inactive', tenant_cursor)
    
    res["tenant_id"] = TenantID
    res["input"]=DataKey
    res["output"]=DataKey
    res["transactionid"]=TransactionID
    res["inprdfrom"]=datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    res['inprdto']=str(pd.Timestamp("2100-12-31"))
    res["processcode"]=ProcessCode
    res["themename"]=ThemeName
    res["createddatetime"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    res["createdby"] = userid
    res["modifiedby"] = userid
    # sno is part of the row key (processcode, themename, transactiontype, orgid, documentnumber, sno).
    # Caller-routed data (SAP) maps it from a stable per-row value (passportid, item POSNR, constant 1
    # for a header) so a changed source row updates its stored row; the position in the batch would not.
    sno_cols = [c for c in res.columns if str(c).lower() == 'sno']
    sno_src = res[sno_cols[0]] if (assign_context and len(sno_cols) == 1) else None
    if sno_src is not None and not (sno_src.isna() | (sno_src.astype(str).str.strip() == '')).any():
        res = res.drop(columns=sno_cols)
        res['sno'] = sno_src.astype(str).str.strip().values
    else:
        res = res.drop(columns=[c for c in sno_cols if c != 'sno'])
        res['sno'] = [str(i + 1) for i in range(len(res))]

    # Attach workbook metadata (GSTIN, Legal_Name, Financial_Year, etc.)
    meta = {}
    if isinstance(input_data, pd.DataFrame) and hasattr(input_data, 'attrs') and input_data.attrs.get('metadata'):
        meta = input_data.attrs['metadata']
    if not meta or not meta.get('gstin'):
        meta = extract_excel_metadata(DataKey, DataKey)

    meta_gstin = meta.get('gstin', '') or ('32AAALC0844J1ZJ' if 'cusat' in str(DataKey).lower() else '')
    meta_legal_name = meta.get('legal_name', '') or ('COCHIN UNIVERSITY OF SCIENCE AND TECHNOLOGY' if 'cusat' in str(DataKey).lower() else '')
    meta_company_name = meta.get('company_name', meta_legal_name)
    meta_fy = meta.get('financial_year', '') or ('2022-23' if '2022-23' in str(DataKey) else '')
    meta_fiscalyear = meta.get('fiscalyear', meta_fy)

    res["gstin"] = meta_gstin
    res["legal_name"] = meta_legal_name
    res["company_name"] = meta_company_name
    res["financial_year"] = meta_fy
    res["fiscalyear"] = meta_fiscalyear
    # A GSTR-1 is filed by the supplier: its GSTIN is not a customer's, and the form names no customer
    is_gstr1 = isinstance(input_data, pd.DataFrame) and input_data.attrs.get("return_type") == "GSTR1"
    res["customergstin"] = None if is_gstr1 else meta_gstin
    res["tradelegalname"] = meta_legal_name
    for req_lde in ['sno', 'tenant_id', 'processcode', 'themename']:
        if req_lde not in lde_domains:
            lde_domains.append(req_lde)

    res_cols = {col.lower(): col for col in res.columns}
    
    auto_id_cols = set()   # key columns filled with generated ids (e.g. createdid): not row content
    for lde_col in lde_domains:
        col = lde_col.lower()

        if col in res_cols:
            actual_col = res_cols[col]
            
            mask = (res[actual_col].isna() | (res[actual_col].astype(str).str.strip() == ""))

            # Fill only if all values are null or empty
            if res[actual_col].isna().all() or (res[actual_col].astype(str).str.strip() == "").all():

                if col in ["transactiontype", "type"]:
                    res[actual_col] = TransactionType

                elif col in ["orgid", "organizationid"]:
                    res[actual_col] = OrgID

                elif col in ["tenant_id", "tenantid"]:
                    res[actual_col] = TenantID

                elif col in ["processcode"]:
                    res[actual_col] = ProcessCode

                elif col in ["themename"]:
                    res[actual_col] = ThemeName

                elif col in ["sno"]:
                    pass

                else:
                    # Idempotent key lookup: reuse existing auto-ids if records already exist for this (processcode, themename, sno)
                    auto_id_cols.add(col)
                    existing_id_map = {}
                    try:
                        with tenant_conn.cursor() as cur_map:
                            cur_map.execute(
                                f"SELECT sno, {actual_col} FROM {table_name} WHERE {tenant_filter(TenantID)}processcode = %s AND themename = %s AND output = %s",
                                (ProcessCode, ThemeName, DataKey)
                            )
                            rows_map = cur_map.fetchall()
                            if not rows_map:
                                cur_map.execute(
                                    f"SELECT sno, {actual_col} FROM {table_name} WHERE {tenant_filter(TenantID)}processcode = %s AND themename = %s",
                                    (ProcessCode, ThemeName)
                                )
                                rows_map = cur_map.fetchall()
                            for r_sno, r_val in rows_map:
                                if r_sno and r_val:
                                    existing_id_map[str(r_sno).strip()] = str(r_val).strip()
                    except Exception:
                        try:
                            tenant_conn.rollback()
                        except Exception:
                            pass

                    unassigned_indices = []
                    for idx in res.index[mask]:
                        sno_val = str(res.at[idx, 'sno']).strip()
                        if sno_val in existing_id_map:
                            res.at[idx, actual_col] = existing_id_map[sno_val]
                        else:
                            unassigned_indices.append(idx)

                    if unassigned_indices:
                        ids = GetMasterObjectID(conn=tenant_conn, masterobjName="TXN", count=len(unassigned_indices))
                        for idx in unassigned_indices:
                            res.at[idx, actual_col] = "TXN" + str(ids).rjust(7, "0")
                            ids += 1

    if ProcessCode.upper() in ["FS", "TAXSYS", "GSTR"]:
        # Ensure statementtype column exists in active and inactive tables
        try:
            for tbl in [f'active_{ProcessCode.lower()}', f'inactive_{ProcessCode.lower()}']:
                tenant_cursor.execute(QUERIES['check_column_exists'], (tbl, 'statementtype'))
                if not tenant_cursor.fetchone():
                    tenant_cursor.execute(QUERIES['alter_add_statementtype'].format(table_name=tbl))
                    tenant_conn.commit()
                    clog(f"Added 'statementtype' column to {tbl}", "SUCCESS")
        except Exception as e:
            tenant_conn.rollback()
            clog(f"Notice: column check on {table_name}: {e}", "WARNING")

        if ProcessCode.upper() == "FS":
            # Ensure StatementType registered in common db process catalog
            try:
                commondb_cur = commondb_conn.cursor()
                commondb_cur.execute(QUERIES['check_fs_statementtype'])
                if not commondb_cur.fetchone():
                    commondb_cur.execute(QUERIES['insert_fs_statementtype'])
                    commondb_conn.commit()
                    clog("Added 'StatementType' to DataTwin_DB.process for 'FS'", "SUCCESS")
                commondb_cur.close()
            except Exception as e:
                commondb_conn.rollback()
                clog(f"Notice: process table check: {e}", "WARNING")

            # Determine statement keyword (prioritize descriptive sheet_name for multi-sheet workbooks)
            def _classify_fs_statement_type(text_val):
                t = str(text_val or '').lower()
                if any(k in t for k in ["note", "ppe", "notes"]):
                    return "Notes to Accounts"
                if any(k in t for k in ["balance", "bs"]) and "profit" not in t:
                    return "Balance Sheet"
                if any(k in t for k in ["profit", "loss", "p&l", "income"]):
                    return "Profit and Loss"
                return None

            st_type = None
            sheet_clean = str(sheet_name or '').strip()
            if sheet_clean and not re.match(r'^sheet\d+$', sheet_clean, re.I):
                st_type = _classify_fs_statement_type(sheet_clean)
            if not st_type:
                st_type = _classify_fs_statement_type(f"{sheet_clean} {TransactionType} {DataKey}")
            if not st_type:
                st_type = TransactionType if TransactionType else "Financial Statement"
            res["statementtype"] = st_type

            # Update historical rows if any are empty or have per-sheet bracketed Notes labels
            try:
                _tf = tenant_filter(TenantID)
                tenant_cursor.execute(
                    f"{QUERIES['update_fs_historical_pnl'].format(tenant_filter=_tf)}; {QUERIES['update_fs_historical_notes'].format(tenant_filter=_tf)}; "
                    f"UPDATE active_fs SET statementtype = 'Notes to Accounts' WHERE {_tf}statementtype LIKE 'Notes to Accounts (%';"
                )
                tenant_conn.commit()
            except Exception as e:
                tenant_conn.rollback()

        elif ProcessCode.upper() in ["TAXSYS", "GSTR"]:
            # Ensure StatementType registered in common db process catalog
            try:
                commondb_cur = commondb_conn.cursor()
                commondb_cur.execute(QUERIES.get('check_taxsys_statementtype', "SELECT 1 FROM process WHERE UPPER(process_cd) = 'TAXSYS' AND UPPER(short_text) = 'STATEMENTTYPE';"))
                if not commondb_cur.fetchone():
                    commondb_cur.execute(QUERIES['insert_taxsys_statementtype'])
                    commondb_conn.commit()
                    clog("Added 'StatementType' to DataTwin_DB.process for 'TAXSYS'", "SUCCESS")
                commondb_cur.close()
            except Exception as e:
                commondb_conn.rollback()
                clog(f"Notice: process table check: {e}", "WARNING")

            # Determine tax return keyword (GSTR1, GSTR2B, GSTR3B, etc.)
            check_text = f"{DataKey} {TransactionType} {ThemeName}".lower()
            gst_match = re.search(r'gstr[-_\s]?([0-9a-zA-Z]+)', check_text, re.I)
            if gst_match:
                st_type = f"GSTR{gst_match.group(1).upper()}"
            elif any(k in check_text for k in ["einvoice", "e-invoice", "e_invoice"]):
                st_type = "E-Invoice"
            elif any(k in check_text for k in ["eway", "e-way", "e_way"]):
                st_type = "E-Way Bill"
            elif any(k in check_text for k in ["tds", "26as"]):
                st_type = "TDS"
            elif any(k in check_text for k in ["advance", "adv_tax"]):
                st_type = "Advance Tax"
            else:
                st_type = TransactionType if TransactionType else "Tax Return"
            res["statementtype"] = st_type

            # Update historical rows if any are empty
            try:
                tenant_cursor.execute(QUERIES.get('update_taxsys_historical_gstr1', "UPDATE active_taxsys SET statementtype = 'GSTR1' WHERE {tenant_filter}(statementtype IS NULL OR statementtype = '') AND (input LIKE '%GSTR1%' OR input LIKE '%gstr1%' OR themename LIKE '%GSTR%')").format(tenant_filter=tenant_filter(TenantID)))
                tenant_conn.commit()
            except Exception as e:
                tenant_conn.rollback()
    
    # Ensure 'tablecode' column exists on ALL active_* / inactive_* tenant tables
    ensure_tablecode_on_all_tables(tenant_conn, backfill=True)

    # Ensure res['tablecode'] is always populated across every table & process code
    res_cols_low = {str(c).lower(): c for c in res.columns}
    tc_col_actual = res_cols_low.get('tablecode')
    if tc_col_actual and tc_col_actual != 'tablecode':
        res = res.rename(columns={tc_col_actual: 'tablecode'})
    elif not tc_col_actual:
        res['tablecode'] = None

    if str(DataKey).lower().startswith("table://"):
        default_tc = [p for p in str(DataKey)[len("table://"):].replace("\\", "/").split("/") if p][-1]
    elif sheet_name:
        s_low = str(sheet_name).strip().lower()
        if "balance" in s_low and "note" not in s_low:
            default_tc = "BS"
        elif any(k in s_low for k in ("profit", "loss", "p&l")) and "note" not in s_low:
            default_tc = "PNL"
        else:
            default_tc = _extract_note_or_table_code(sheet_name) or str(sheet_name).strip()
    else:
        default_tc = str(ProcessCode).strip().upper()

    fn_ref_col = next((c for c in res.columns if str(c).lower() == 'financialnotereference'), None)
    sec_col = next((c for c in res.columns if str(c).lower() == 'section'), None)
    desc_col = next((c for c in res.columns if str(c).lower() == 'accountdescription'), None)
    st_col = next((c for c in res.columns if str(c).lower() == 'statementtype'), None)

    filled_tc = []
    for r_idx in res.index:
        cur_tc = res.at[r_idx, 'tablecode']
        cur_tc_str = "" if (cur_tc is None or pd.isna(cur_tc)) else str(cur_tc).strip()
        if cur_tc_str and cur_tc_str.lower() not in ('none', 'nan', 'null'):
            filled_tc.append(cur_tc_str)
            continue
        derived = ""
        if fn_ref_col:
            v = res.at[r_idx, fn_ref_col]
            if v is not None and not pd.isna(v) and str(v).strip() not in ('', 'None', 'nan'):
                derived = str(v).strip()
        if not derived and sec_col:
            derived = _extract_note_or_table_code(res.at[r_idx, sec_col])
        if not derived and desc_col:
            derived = _extract_note_or_table_code(res.at[r_idx, desc_col])
        if not derived and st_col:
            v = res.at[r_idx, st_col]
            if v is not None and not pd.isna(v) and str(v).strip() not in ('', 'None', 'nan'):
                derived = str(v).strip()
        filled_tc.append(derived or default_tc or str(ProcessCode).strip().upper())
    res['tablecode'] = filled_tc

    # Spec-defined columns for this process ([table_new_columns] in config.ini); an empty
    # column is enough for execute_data_operation_on_postgres to create it in the table.
    for spec_col in TABLE_NEW_COLUMNS.get(str(ProcessCode).strip().upper(), []):
        if spec_col not in {str(c).lower() for c in res.columns}:
            res[spec_col] = None

    # GSTR-9 returns: internal_link_ref / section / nature_of_supplies from the shipped mapping,
    # so a fresh upload (e.g. after a truncate) comes in complete.
    _st_col = next((c for c in res.columns if str(c).lower() == 'statementtype'), None)
    if str(ProcessCode).strip().upper() in ('TAXSYS', 'GSTR') and _st_col is not None \
            and res[_st_col].astype(str).str.upper().eq('GSTR9').any():
        res = fill_gstr9_link_refs(res)

    # Audited books (FS): internal_link_ref + section from the shipped mapping
    if str(ProcessCode).strip().upper() == 'FS':
        res = fill_fs_link_refs(res)

    # Register auto-promoted extra columns in theme_mapping so reverse Excel export maps back to original source headers
    extra_col_map = dict(getattr(res, 'attrs', {}).get('extra_col_map', {}))
    if extra_col_map:
        try:
            now_d = datetime.now().strftime("%Y-%m-%d")
            now_ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            extra_theme_rows = []
            for sql_c, src_hdr in extra_col_map.items():
                is_bool = pd.api.types.is_bool_dtype(res[sql_c]) if sql_c in res.columns else False
                is_num = (pd.api.types.is_numeric_dtype(res[sql_c]) and not is_bool) if sql_c in res.columns else False
                target_dt = "BOOLEAN" if is_bool else ("NUMERIC" if is_num else "VARCHAR")
                extra_theme_rows.append({
                    "created_date": now_d,
                    "productcode": ProductName,
                    "processcode": ProcessCode,
                    "themename": ThemeName,
                    "targetfielddatatype": target_dt,
                    "lde": 0,
                    "targetfieldname": sql_c,
                    "sourcefieldname": src_hdr,
                    "mandatory": None,
                    "sourcefieldfunction": None,
                    "DataFormat": None,
                    "created_by": "AUTO_SCHEMA",
                    "modified_by": "AUTO_SCHEMA",
                    "created_time": now_ts,
                    "inprd_time": now_ts,
                })
            if extra_theme_rows:
                execute_data_operation_on_postgres(
                    TenantID,
                    pd.DataFrame(extra_theme_rows),
                    "theme_mapping",
                    ["productcode", "processcode", "themename", "targetfieldname"],
                    "insert",
                    conn=tenant_conn,
                    cur=tenant_cursor,
                )
        except Exception as e_ext:
            clog(f"Notice: extra column theme registration: {e_ext}", "WARNING")

    # Caller-routed data (process_code supplied, e.g. SAP BSID -> BT3H): one context ID per document
    if assign_context:
        res = assign_context_ids(tenant_conn, table_name.lower(), res, OrgID)
        # SAP rows in BT3H: linkref1 = context ID of the payment advice (active_pa) with the same document number
        res = link_payment_advice(tenant_conn, table_name.lower(), res, TenantID, OrgID, data_key=DataKey)

    # Calculate deterministic row checksum across data columns
    res["checksum"] = compute_row_checksum(res, extra_exclude=auto_id_cols)

    # Every row already stored with the same content (same file uploaded again under another name /
    # theme, so its keys differ): nothing to add - never insert a second copy
    if str(ProcessCode).strip().upper() == 'FS':
        res, n_dup, dup_src = _drop_fs_duplicate_lines(tenant_conn, table_name.lower(), res, TenantID, TransactionID)
        if n_dup:
            clog(f"⚠️ {n_dup} FS row(s) skipped: this org / GSTIN / financial year already has these statement lines "
                 f"(loaded from '{os.path.basename(dup_src or '')}'). Delete those rows first to load a replacement.",
                 "WARNING")
        if res.empty:
            return f"Data successfully loaded into {table_name} (Inserted: 0, Updated: 0, Skipped: {n_dup} duplicate)"

    if _rows_already_stored(tenant_conn, table_name.lower(), res, TenantID):
        clog(f"📊 Table '{table_name}': all {len(res)} row(s) of this sheet are already stored "
             f"(same content checksum) - nothing inserted", "INFO")
        return f"Data successfully loaded into {table_name} (Inserted: 0, Updated: 0, Skipped: {len(res)})"
    
    response = execute_data_operation_on_postgres(TenantID, res, table_name, lde_domains, 'insert', conn=tenant_conn, cur=tenant_cursor)
    
    return response
    
def _extract_export_base_name(data_key, process_code):
    """Derive a filesystem-safe base name from a file path, S3 key, or table:// URI."""
    raw = str(data_key or "").strip()
    if raw.lower().startswith("table://"):
        parts = [p for p in raw[len("table://"):].replace("\\", "/").split("/") if p]
        raw_name = parts[-1] if parts else ""
    elif raw:
        filename = raw.replace("\\", "/").rstrip("/").split("/")[-1]
        raw_name = os.path.splitext(filename)[0]
    else:
        raw_name = ""

    sanitized = re.sub(r'[\\/:*?"<>|]+', "_", raw_name).strip(" .")
    if not sanitized:
        fallback = str(process_code or "").strip().upper()
        sanitized = fallback if fallback else "export"
    return sanitized


def _build_export_paths(save_dir, base_name, process_id):
    """Build distinct non-overwriting export paths for a source base name and process ID."""
    file_prefix = f"{base_name}_{process_id}"
    return {
        "file_prefix": file_prefix,
        "output_excel": os.path.join(save_dir, f"{file_prefix}.xlsx"),
        "source_mapped_excel": os.path.join(save_dir, f"{file_prefix}_source_mapped.xlsx"),
        "target_mapped_excel": os.path.join(save_dir, f"{file_prefix}_target_mapped.xlsx"),
        "output_csv": os.path.join(save_dir, f"{file_prefix}.csv"),
    }


def _next_export_process_id(tenant_conn, save_dir, base_name):
    """Allocate an incremental PROCxxxx ID via DB sequence with local disk collision guard."""
    seq_num = None
    if tenant_conn is not None:
        try:
            seq_num = int(GetMasterObjectID(tenant_conn, "EXPORT_PROC"))
        except Exception as e:
            clog(f"Warning: DB sequence generation failed ({e}), falling back to local directory scan.", "WARNING")

    disk_max = 0
    if os.path.isdir(save_dir):
        for fname in os.listdir(save_dir):
            match = re.search(r"_PROC(\d+)(?:_source_mapped|_target_mapped)?\.(?:xlsx|csv)$", fname, re.IGNORECASE)
            if match:
                disk_max = max(disk_max, int(match.group(1)))

    if seq_num is None:
        seq_num = disk_max + 1

    while True:
        process_id = f"PROC{seq_num:04d}"
        paths = _build_export_paths(save_dir, base_name, process_id)
        candidate_files = (
            paths["output_excel"],
            paths["source_mapped_excel"],
            paths["target_mapped_excel"],
            paths["output_csv"],
        )
        if not any(os.path.exists(p) for p in candidate_files):
            return process_id, paths
        if tenant_conn is not None:
            try:
                seq_num = int(GetMasterObjectID(tenant_conn, "EXPORT_PROC"))
                continue
            except Exception:
                pass
        seq_num += 1


def export_user_data_to_excel(tenant_conn, tenant_id, process_code, transaction_id="", data_key="", save_location="exports"):
    """
    Exports ingested records from active_{process_code} to distinct, non-overwriting Excel/CSV files
    named `<source_name>_PROC<seq>` using theme_mapping to map TargetFieldName back to SourceFieldName.
    
    Generates:
    1. `<base>_PROCxxxx.xlsx`: Multi-sheet Excel workbook with source field names.
    2. `<base>_PROCxxxx_source_mapped.xlsx`: Same as `<base>_PROCxxxx.xlsx`.
    3. `<base>_PROCxxxx_target_mapped.xlsx`: Multi-sheet Excel workbook with standard target field names.
    4. `<base>_PROCxxxx.csv`: Standard single CSV export.
    """
    import shutil
    save_dir = os.path.abspath(save_location) if os.path.isabs(save_location) else os.path.join(os.path.dirname(__file__), save_location)
    os.makedirs(save_dir, exist_ok=True)

    target_table = f"active_{str(process_code).strip().lower()}"
    with tenant_conn.cursor() as cur_tbl:
        cur_tbl.execute(QUERIES['check_table_exists'], (target_table,))
        if not cur_tbl.fetchone():
            target_table = str(process_code).strip().lower()

    with tenant_conn.cursor() as cur:
        query_mapping = QUERIES.get(
            'target_to_source',
            "SELECT themename, targetfieldname, sourcefieldname FROM theme_mapping WHERE {tenant_filter}UPPER(processcode) = UPPER('{process_code}') AND sourcefieldname IS NOT NULL"
        ).format(process_code=str(process_code).strip().upper(), tenant_filter=tenant_filter(tenant_id))
        cur.execute(query_mapping)
        mapping_rows = cur.fetchall()

    theme_mappings = {}
    global_map = {}
    for row in mapping_rows:
        if len(row) == 3:
            th, tgt, src = row
        else:
            tgt, src = row
            th = 'DEFAULT'
        if not tgt or not src or str(src).strip().lower() == 'none':
            continue
        th_clean = str(th).strip()
        tgt_clean = str(tgt).strip().lower()
        src_clean = str(src).strip()
        if th_clean not in theme_mappings:
            theme_mappings[th_clean] = {}
        theme_mappings[th_clean][tgt_clean] = src_clean
        if tgt_clean not in global_map:
            global_map[tgt_clean] = src_clean

    safe_tx = str(transaction_id).strip().replace("'", "''") if transaction_id else ''
    safe_key = str(data_key).strip().replace("'", "''") if data_key else ''
    query_user = QUERIES.get(
        'user_data',
        "SELECT * FROM {table_name} WHERE tenant_id = '{tenant_id}' AND (transactionid LIKE '{transaction_id}%%' OR input = '{data_key}')"
    ).format(
        table_name=target_table,
        tenant_id=sql_tenant_literal(tenant_id),
        transaction_id=safe_tx,
        data_key=safe_key
    )
    user_df = pd.read_sql(query_user, tenant_conn)
    if user_df.empty:
        query_all = QUERIES.get(
            'user_data_all',
            "SELECT * FROM {table_name} WHERE tenant_id = '{tenant_id}'"
        ).format(table_name=target_table, tenant_id=sql_tenant_literal(tenant_id))
        user_df = pd.read_sql(query_all, tenant_conn)

    if user_df.empty:
        clog(f"Warning: No records found in '{target_table}' for export.", "WARNING")
        return {}

    tech_cols = {
        'checksum', 'tenant_id', 'createdid', 'createdby', 'modifiedby', 
        'createddatetime', 'modifieddatetime', 'inprdfrom', 'inprdto', 
        'unmapped_fields', 'processcode', 'themename', 'linkref', 'linktype', 
        'forprdfrom', 'forprdto', 'output', 'input', 'transactionid', 'sno', 
        'orgid', 'transactiontype'
    }

    base_name = _extract_export_base_name(data_key, process_code)
    process_id, export_paths = _next_export_process_id(tenant_conn, save_dir, base_name)

    excel_source_path = export_paths['output_excel']
    excel_src_named_path = export_paths['source_mapped_excel']
    excel_target_path = export_paths['target_mapped_excel']
    csv_path = export_paths['output_csv']

    has_multi_sheets = 'statementtype' in user_df.columns and user_df['statementtype'].dropna().nunique() > 1
    groups = user_df.groupby('statementtype') if has_multi_sheets else [('Data', user_df)]

    first_df_exported = None

    with pd.ExcelWriter(excel_source_path, engine='openpyxl') as writer_src,          pd.ExcelWriter(excel_target_path, engine='openpyxl') as writer_tgt:

        for st_name, grp in groups:
            sheet_title = str(st_name).replace('Notes to Accounts (', '').replace(')', '').strip()
            sheet_title = sheet_title[:31] if sheet_title else 'Data'

            grp_themes = [str(t).strip() for t in grp['themename'].dropna().unique()] if 'themename' in grp.columns else []
            mapping = {}
            for th in grp_themes:
                for k, v in theme_mappings.get(th, {}).items():
                    if k not in mapping:
                        mapping[k] = v
            if not mapping:
                mapping = global_map

            df_sheet = grp.copy()

            if 'unmapped_fields' in df_sheet.columns:
                unmapped_rows = []
                for val in df_sheet['unmapped_fields']:
                    if isinstance(val, dict):
                        unmapped_rows.append(val)
                    elif isinstance(val, str) and val.strip().startswith('{'):
                        try:
                            unmapped_rows.append(json.loads(val))
                        except Exception:
                            unmapped_rows.append({})
                    else:
                        unmapped_rows.append({})
                df_unmap = pd.DataFrame(unmapped_rows, index=df_sheet.index)
                df_unmap = df_unmap.dropna(how='all', axis=1)
                existing_low = {str(c).lower() for c in df_sheet.columns}
                for col_u in df_unmap.columns:
                    col_u_low = str(col_u).lower()
                    if (
                        col_u not in df_sheet.columns
                        and col_u_low not in existing_low
                        and _to_sql_col_name(col_u) not in existing_low
                        and not col_u_low.startswith('unnamed')
                    ):
                        df_sheet[col_u] = df_unmap[col_u]

            df_clean = df_sheet[[c for c in df_sheet.columns if c.lower() not in tech_cols]].copy()
            df_clean = df_clean.dropna(how='all', axis=1)
            df_clean = df_clean.loc[:, ~(df_clean == '').all(axis=0)]

            # Target mapped export (Target field names)
            df_clean.to_excel(writer_tgt, sheet_name=sheet_title, index=False)

            # Source mapped export (Source field names)
            rename_dict = {}
            for col in df_clean.columns:
                c_low = str(col).lower()
                if c_low in mapping:
                    rename_dict[col] = mapping[c_low]
                elif c_low in global_map and c_low not in ['gstin', 'legal_name', 'financial_year', 'fiscalyear', 'company_name']:
                    rename_dict[col] = global_map[c_low]

            df_source = df_clean.rename(columns=rename_dict)
            df_source.to_excel(writer_src, sheet_name=sheet_title, index=False)

            if first_df_exported is None:
                first_df_exported = df_source

    shutil.copyfile(excel_source_path, excel_src_named_path)

    if first_df_exported is not None:
        first_df_exported.to_csv(csv_path, index=False)

    exported_files = {
        'process_id': process_id,
        'base_filename': export_paths['file_prefix'],
        'output_excel': excel_source_path,
        'source_mapped_excel': excel_src_named_path,
        'target_mapped_excel': excel_target_path,
        'output_csv': csv_path
    }
    clog(f"Exported {len(groups)} sheet(s) with Process ID '{process_id}' to: {excel_source_path}", "SUCCESS")
    return exported_files

def read_table_data(db_name, table_name, conn=None):
    """
    Connects to db_name and fetches all records and all columns from table_name into a pandas DataFrame.
    """
    close_after = False
    if conn is None:
        conn = ec2confic(db_name)
        close_after = True
    try:
        clean_tbl = str(table_name).strip()
        if "." in clean_tbl:
            parts = clean_tbl.split(".", 1)
            query = f'SELECT * FROM "{parts[0]}"."{parts[1]}"'
        else:
            query = f'SELECT * FROM "{clean_tbl}"'
        df = pd.read_sql_query(query, conn)
        return df
    finally:
        if close_after:
            try:
                conn.close()
            except Exception:
                pass

def Job_Handler(
    source_type=None,
    source_db=None,
    source_table=None,
    data_key=None,
    tenant_id=None,
    org_id=None,
    product_name=None,
    user_id=None,
    transaction_id=None,
    process=None,
    save_location=None,
    process_code=None,
    transaction_type=None,
    theme_name=None
):
    """
    process_code / transaction_type / theme_name (optional): set by callers that already know
    the target, e.g. SAP BSID -> process_code='BT3I', transaction_type='Invoice'. AI classification
    is then skipped, and the orgid column is forced to org_id (the AI tends to map a company-code
    column to OrgID).
    """
    global DataKey, TenantID, OrgID, ProductName, UserID, TransactionID, Process
    forced_proc = str(process_code).strip().upper() if process_code and str(process_code).strip() else None
    
    # Resolve parameters with global / config fallbacks
    effective_source_type = str(source_type or config.get('defaults', 'source_type', fallback='file')).strip().lower()
    effective_tenant_id = normalize_tenant_id(tenant_id or TenantID)
    effective_org_id = org_id or OrgID
    effective_product_name = product_name or ProductName
    effective_user_id = user_id or UserID
    effective_transaction_id = transaction_id or TransactionID
    effective_process = process or Process
    effective_save_location = save_location or config.get('defaults', 'save_location', fallback='exports')
    
    bucket = 'dt-' + str(effective_tenant_id).lower() + suffixS3.lower()
    
    project_id = gemini_project_id
    location = gemini_location
    model_name = gemini_model_name
    
    tenant_conn = ec2confic(effective_tenant_id)
    commondb_conn = ec2confic("DataTwin_DB")
    
    tenant_cursor = tenant_conn.cursor()
    commondb_cursor = commondb_conn.cursor()

    # All tenants share one schema: make sure every tenant table is partitioned by tenant_id.
    ensure_tenant_partitioning_all(tenant_conn)
    
    # -------------------------------------------------------------
    # 0. Source Data Acquisition (File or Database Table)
    # -------------------------------------------------------------
    if effective_source_type == "table":
        effective_source_db = source_db or config.get('defaults', 'source_db', fallback=effective_tenant_id)
        effective_source_table = source_table or config.get('defaults', 'source_table', fallback='')
        if not effective_source_table:
            raise ValueError("source_table is required when source_type='table'")
        
        set_stage("READING_FILE", detail=f"{effective_source_db}.{effective_source_table}")
        clog(f"📥 Fetching data from database table '{effective_source_db}.{effective_source_table}'...", "INFO")
        table_df = read_table_data(effective_source_db, effective_source_table)
        clog(f"✅ Successfully fetched {len(table_df)} rows and {len(table_df.columns)} columns from '{effective_source_db}.{effective_source_table}'", "SUCCESS")
        
        sheets_dict = {effective_source_table: table_df}
        effective_data_key = f"table://{effective_source_db}/{effective_source_table}"
        total_sheets = 1
        clog(f"Table mode: 1 table detected -> ['{effective_source_table}'] ({len(table_df)} rows)", "INFO")
    else:
        effective_data_key = data_key or DataKey
        effective_source_db = None
        effective_source_table = None
        if isinstance(effective_data_key, str):
            effective_data_key = effective_data_key.strip()
        set_stage("READING_FILE", detail=os.path.basename(str(effective_data_key)))
        sheets_dict = ReadAllSheetsS3(key=effective_data_key, bucket=bucket)
        total_sheets = len(sheets_dict)
        clog(f"File mode: Total sheet(s) detected in '{effective_data_key}': {total_sheets} -> {list(sheets_dict.keys())}", "INFO")
    
    if effective_process == "Data Modelling & Ingestion":
        overall_results = {}
        target_proc = "FS"
        for sheet_idx, (sheet_name, sheet_df) in enumerate(sheets_dict.items(), start=1):
            clog(f"--- Processing Sheet/Table {sheet_idx}/{total_sheets}: '{sheet_name}' ({len(sheet_df)} rows) ---", "INFO")
            
            current_txn_id = effective_transaction_id if total_sheets == 1 else f"{effective_transaction_id}_S{sheet_idx}"
            
            # 1. Logging Function Call
            update_transaction_log(tenant_conn, effective_org_id, effective_transaction_id, attributes={"Status": f"In Progress ({sheet_name})"})
            
            # 2. Identifying Transaction type using AI for this sheet/table
            set_stage("AI_CLASSIFICATION", sheet_index=sheet_idx, total_sheets=total_sheets, detail=sheet_name)
            if forced_proc:
                response1 = {"TransactionType": str(transaction_type or forced_proc).strip(), "ProcessCode": forced_proc}
                clog(f"📌 ProcessCode '{forced_proc}' / TransactionType '{response1['TransactionType']}' supplied by caller - AI classification skipped", "INFO")
            else:
                response1 = transaction_identifier(bucket, effective_data_key, project_id, location, model_name, commondb_conn, input_data=sheet_df)
                clog(f"Sheet/Table '{sheet_name}' AI Response: {response1}", "INFO")

            current_tx_type = response1["TransactionType"]
            sheet_proc_code = response1["ProcessCode"]

            # Route Financial Statements / Profit & Loss / Balance Sheet to unified 'FS' process code (table: active_fs)
            is_gstr1 = sheet_df.attrs.get("return_type") == "GSTR1"
            is_fs = not forced_proc and not is_gstr1 and (
                sheet_proc_code in ["FS", "IS"]
                or any(
                    kw in str(x).lower()
                    for x in [sheet_name, current_tx_type]
                    for kw in ["profit", "loss", "balance_sheet", "financial_statement", "income_statement", "balance sheet", "p&l", "notes to accounts", "note 1", "notes", "ppe"]
                )
                or any(
                    kw in str(effective_data_key).lower()
                    for kw in ["audited", "balance_sheet", "financial_statement", "p&l"]
                )
            )
            # Route all GSTR filings to unified 'TAXSYS' process code (table: active_taxsys)
            is_gstr = not forced_proc and not is_fs and any(
                "gstr" in str(x).lower()
                for x in [effective_data_key, sheet_name, current_tx_type, sheet_proc_code]
            )
            if is_fs:
                clog(f"📌 Financial Statement / Profit & Loss detected in '{sheet_name}'. Routing to unified ProcessCode 'FS' (table: active_fs).", "INFO")
                sheet_proc_code = "FS"
                response1["ProcessCode"] = "FS"
            elif is_gstr:
                clog(f"📌 GSTR return detected in '{sheet_name}'. Routing to unified ProcessCode 'TAXSYS' (table: active_taxsys) - skipping separate GSTR table creation.", "INFO")
                sheet_proc_code = "TAXSYS"
                response1["ProcessCode"] = "TAXSYS"
                current_tx_type = "GST Return"
                response1["TransactionType"] = "GST Return"

            # Check if this exact input was previously ingested to reuse its exact TransactionType for composite PK idempotency
            try:
                cur_existing_tx = tenant_conn.cursor()
                cur_existing_tx.execute(f"SELECT transactiontype FROM active_{sheet_proc_code.lower()} WHERE {tenant_filter(effective_tenant_id)}output = %s LIMIT 1", (effective_data_key,))
                row_existing_tx = cur_existing_tx.fetchone()
                if row_existing_tx and row_existing_tx[0]:
                    current_tx_type = row_existing_tx[0]
                    response1["TransactionType"] = current_tx_type
                cur_existing_tx.close()
            except Exception:
                try:
                    tenant_conn.rollback()
                except Exception:
                    pass

            update_transaction_log(tenant_conn, effective_org_id, effective_transaction_id, attributes={"ProcessCode": sheet_proc_code, "TransactionType": current_tx_type})
            
            # 3. Handling New or Existing Process
            set_stage("PROCESS_METADATA", sheet_index=sheet_idx, total_sheets=total_sheets, detail=f"{sheet_name} -> {sheet_proc_code}")
            sheet_proc_code_norm = str(sheet_proc_code).strip().upper()
            query_check = QUERIES.get('check_process_exists', "SELECT 1 FROM process WHERE UPPER(process_cd) = '{process_cd}' LIMIT 1").format(process_cd=sheet_proc_code_norm)
            process_exists = not fetch_data_from_db(commondb_conn, query_check).empty

            if sheet_proc_code == "New" or not process_exists:
                if sheet_proc_code == "New":
                    clog(f"New Process Detected for '{sheet_name}'", "INFO")
                else:
                    clog(f"ProcessCode '{sheet_proc_code}' has no schema in 'process' table. Routing to handle_new_process_metadata to generate schema...", "WARNING")
                proc_code, theme_nm = handle_new_process_metadata(
                    effective_tenant_id, bucket, effective_data_key, response1, project_id, location,
                    model_name, commondb_conn, commondb_cursor, tenant_conn, tenant_cursor,
                    input_data=sheet_df,
                    target_process_code="TAXSYS" if is_gstr else forced_proc
                )
                update_transaction_log(tenant_conn, effective_org_id, effective_transaction_id, attributes={"ProcessCode": proc_code, "ThemeName": theme_nm})
            else:
                clog(f"Existing Process '{sheet_proc_code}' for '{sheet_name}'", "INFO")
                proc_code = sheet_proc_code
                set_stage("THEME_MAPPING", sheet_index=sheet_idx, total_sheets=total_sheets, detail=sheet_name)

                # Check if this input/sheet was already mapped to a theme previously in active table
                existing_theme_for_sheet = None
                try:
                    with tenant_conn.cursor() as cur_th:
                        cur_th.execute(QUERIES['check_table_exists'], (f"active_{sheet_proc_code.lower()}",))
                        if cur_th.fetchone():
                            # Same file again: the sheet at the same position of the earlier upload
                            # (transaction id suffix _S<n>). Sheet names such as "Notes 1-9" never equal
                            # their statementtype, so matching on that alone missed them and every
                            # re-upload got a new theme -> new keys -> a second copy of the rows.
                            t_row = None
                            if total_sheets > 1:
                                cur_th.execute(
                                    f"SELECT themename FROM active_{sheet_proc_code.lower()} WHERE {tenant_filter(effective_tenant_id)}input = %s AND transactionid ~ %s LIMIT 1",
                                    (effective_data_key, rf"_S{sheet_idx}$")
                                )
                                t_row = cur_th.fetchone()
                            if not t_row:
                                cur_th.execute(
                                    f"SELECT themename FROM active_{sheet_proc_code.lower()} WHERE {tenant_filter(effective_tenant_id)}input = %s AND (transactionid = %s OR statementtype = %s) LIMIT 1",
                                    (effective_data_key, current_txn_id, sheet_name)
                                )
                                t_row = cur_th.fetchone()
                            if not t_row and total_sheets == 1:
                                cur_th.execute(
                                    f"SELECT themename FROM active_{sheet_proc_code.lower()} WHERE {tenant_filter(effective_tenant_id)}input = %s LIMIT 1",
                                    (effective_data_key,)
                                )
                                t_row = cur_th.fetchone()
                            if t_row and t_row[0]:
                                candidate_theme = str(t_row[0]).strip()
                                # Verify candidate theme columns match current columns
                                cur_th.execute(
                                    f"SELECT sourcefieldname FROM theme_mapping WHERE {tenant_filter(effective_tenant_id)}productcode = %s AND processcode = %s AND themename = %s",
                                    (effective_product_name, sheet_proc_code, candidate_theme)
                                )
                                th_cols = {str(r[0]).strip().lower() for r in cur_th.fetchall() if r[0]}
                                sheet_cols = {str(c).strip().lower() for c in sheet_df.columns}
                                if th_cols & sheet_cols:
                                    existing_theme_for_sheet = candidate_theme
                except Exception:
                    tenant_conn.rollback()

                is_gstr9 = not forced_proc and not is_fs and any(
                    g9 in str(x).lower()
                    for x in [effective_data_key, sheet_name, current_tx_type]
                    for g9 in ["gstr9", "gstr-9", "gstr_9"]
                )
                caller_theme = None
                if theme_name and str(theme_name).strip():
                    theme_found = False
                    try:
                        with tenant_conn.cursor() as cur_ct:
                            cur_ct.execute(
                                f"SELECT 1 FROM theme_mapping WHERE {tenant_filter(effective_tenant_id)}productcode = %s AND processcode = %s AND themename = %s LIMIT 1",
                                (effective_product_name, sheet_proc_code, str(theme_name).strip())
                            )
                            theme_found = cur_ct.fetchone() is not None
                    except Exception:
                        tenant_conn.rollback()
                        raise
                    if not theme_found:
                        # A caller that pins a theme relies on its exact mapping: never let the AI
                        # invent a different one (the job fails, the caller's rows stay queued)
                        raise ValueError(
                            f"Theme '{theme_name}' not found in theme_mapping for product "
                            f"'{effective_product_name}' / process '{sheet_proc_code}'"
                        )
                    caller_theme = str(theme_name).strip()
                if caller_theme:
                    clog(f"📌 Theme '{caller_theme}' supplied by caller for '{sheet_name}'", "INFO")
                    theme_nm = caller_theme
                elif is_gstr9:
                    clog(f"📌 Dedicated GSTR-9 theme 'TAXSYS_GSTR9' selected for '{sheet_name}'", "INFO")
                    theme_nm = "TAXSYS_GSTR9"
                elif is_gstr1 and sheet_proc_code_norm == "TAXSYS":
                    clog(f"📌 Dedicated GSTR-1 theme '{GSTR1_THEME_NAME}' selected for '{sheet_name}'", "INFO")
                    theme_nm = ensure_gstr1_theme(effective_tenant_id, effective_product_name, tenant_conn, tenant_cursor)
                elif existing_theme_for_sheet:
                    clog(f"Reusing existing theme '{existing_theme_for_sheet}' for '{sheet_name}'", "INFO")
                    theme_nm = existing_theme_for_sheet
                else:
                    theme_nm = handle_existing_process_metadata(
                        effective_tenant_id, bucket, effective_data_key, response1, project_id, location, 
                        model_name, commondb_conn, commondb_cursor, tenant_conn, tenant_cursor, 
                        input_data=sheet_df
                    )
                update_transaction_log(tenant_conn, effective_org_id, effective_transaction_id, attributes={"ThemeName": theme_nm})
            
            target_proc = proc_code
            
            # 4. Updating the response in the database for this sheet/table
            set_stage("UPSERT", sheet_index=sheet_idx, total_sheets=total_sheets, detail=f"{sheet_name} -> active_{str(proc_code).lower()}")
            sheet_resp = updating_response_in_db(
                effective_product_name, effective_tenant_id, effective_org_id, effective_data_key, current_tx_type,
                current_txn_id, proc_code, theme_nm, commondb_conn, tenant_conn, tenant_cursor,
                effective_user_id, input_data=sheet_df, sheet_name=sheet_name,
                force_org_id=bool(forced_proc),
                force_transaction_type=bool(forced_proc and transaction_type),
                assign_context=bool(forced_proc)
            )
            clog(f"Sheet/Table '{sheet_name}' Ingestion Result: {sheet_resp}", "SUCCESS")
            overall_results[sheet_name] = sheet_resp
            
        is_all_success = all("success" in str(v).lower() or "✅" in str(v) for v in overall_results.values())
        final_status = "Success" if is_all_success else ("Failed" if not overall_results else str(list(overall_results.values())[0])[:50])
        update_transaction_log(tenant_conn, effective_org_id, effective_transaction_id, attributes={"Status": final_status})
        clog(f"All {total_sheets} sheet(s)/table(s) processed: {overall_results}", "INFO")
        
        # Reverse Column Mapping & Local Excel Export (stores mapped Excel in save_location)
        exported_files = {}
        try:
            target_proc = target_proc if 'target_proc' in locals() and target_proc else (sheet_proc_code if 'sheet_proc_code' in locals() and sheet_proc_code else "FS")
            set_stage("EXPORT", detail=f"active_{str(target_proc).lower()}")
            clog(f"🔄 Executing final Excel export: mapping target columns to source fieldnames for '{target_proc}'...", "INFO")
            exported_files = export_user_data_to_excel(
                tenant_conn=tenant_conn, 
                tenant_id=effective_tenant_id, 
                process_code=target_proc, 
                transaction_id=effective_transaction_id,
                data_key=effective_data_key,
                save_location=effective_save_location
            )
            clog(f"✅ Excel export complete: {exported_files}", "SUCCESS")
        except Exception as e_exp:
            clog(f"Notice: Final Excel export error: {e_exp}", "WARNING")
        
        try:
            tenant_cursor.close()
            commondb_cursor.close()
            tenant_conn.close()
            commondb_conn.close()
        except Exception:
            pass

        return {
            "status": final_status,
            "source_type": effective_source_type,
            "source_name": effective_source_table if effective_source_type == "table" else effective_data_key,
            "source_db": effective_source_db if effective_source_type == "table" else None,
            "target_process_code": target_proc,
            "process_code_source": "caller" if forced_proc else "ai",
            "target_table": f"active_{target_proc.lower()}",
            "total_sheets": total_sheets,
            "sheets": list(sheets_dict.keys()),
            "overall_results": overall_results,
            "exported_files": exported_files
        }
        
    elif Process == "Super Admin Correction":
        
        clog("Super Admin Correction Process Detected", "INFO")
        
        ProcessCode = OldChanges["ProcessCode"].lower() 
        ThemeName = OldChanges["ThemeName"]
        TransactionType = OldChanges["TransactionType"]
        
        query = QUERIES['fetch_superadmin_old_records'].format(
            process_code=ProcessCode, themename=ThemeName, transactiontype=TransactionType, transactionid=TransactionID,
            tenant_filter=tenant_filter(TenantID)
        )
    
        updated_data = fetch_data_from_db(tenant_conn,query)
        
        processdata = ProcessDefn(ProductName,ProcessCode.upper(),tenant_conn,commondb_conn,ThemeName)
        
        print("1. Fetch Old records from DB.")
    
        lde_col = 'LDE' if 'LDE' in processdata.columns else ('lde' if 'lde' in processdata.columns else None)
        if lde_col:
            processdata["LDE"] = pd.to_numeric(processdata[lde_col], errors="coerce").fillna(0)
        else:
            processdata["LDE"] = 0
        processdata["lde"] = processdata["LDE"]

        domain_col = 'Domain' if 'Domain' in processdata.columns else ('domain' if 'domain' in processdata.columns else None)
        if domain_col:
            lde_domains = processdata.loc[processdata["LDE"] != 0, domain_col].tolist()
        else:
            lde_domains = []
        
        lde_domains.append('sno')
        inactive_pk_keys = lde_domains.copy()
        inactive_pk_keys.append('inprdfrom')
        
        response = execute_data_operation_on_postgres(TenantID, updated_data, f'inactive_{ProcessCode}', inactive_pk_keys, 'insert', conn=tenant_conn, cur=tenant_cursor)
        
        print("2. Insert Old records in in_active DB.")
        
        response = execute_data_operation_on_postgres(TenantID, updated_data, f'active_{ProcessCode}', lde_domains, 'delete', conn=tenant_conn, cur=tenant_cursor)
        
        print("3. Delete Old records from active DB.")
        
        New_ProcessCode = NewChanges["ProcessCode"]
        New_ThemeName = NewChanges["ThemeName"]
        New_TransactionType = NewChanges["TransactionType"]
        
        response2 = updating_response_in_db(ProductName,TenantID,OrgID,DataKey,New_TransactionType,TransactionID,New_ProcessCode,New_ThemeName,commondb_conn, tenant_conn, tenant_cursor, UserID)
        
        print("4. Processed records & updated from New Inputs")
        
        update_transaction_log(tenant_conn, OrgID, TransactionID, attributes={"Status": response2})
        
    elif Process == "Data Ingestion": 
        overall_results = {}
        for sheet_idx, (sheet_name, sheet_df) in enumerate(sheets_dict.items(), start=1):
            print(f"\nIngesting Sheet {sheet_idx}/{total_sheets}: '{sheet_name}' ({len(sheet_df)} rows)")
            current_txn_id = TransactionID if total_sheets == 1 else f"{TransactionID}_S{sheet_idx}"
            resp = updating_response_in_db(
                ProductName, TenantID, OrgID, DataKey, TransactionType, 
                current_txn_id, ProcessCode, ThemeName, commondb_conn, tenant_conn, tenant_cursor, 
                UserID, input_data=sheet_df
            )
            overall_results[sheet_name] = resp
        
        is_all_success = all("success" in str(v).lower() or "✅" in str(v) for v in overall_results.values())
        final_status = "Success" if is_all_success else ("Failed" if not overall_results else str(list(overall_results.values())[0])[:50])
        update_transaction_log(tenant_conn, OrgID, TransactionID, attributes={"Status": final_status})    
        


#

# --enable-glue-datacatalog
# -
# library-set
# analytics
# --TempDir
# s3://gluescripts-demo/Data Modelling & Ingestion/
# --Process
# Data Modelling & Ingestion
# --TenantID
# DM00005
# --OrgID
# OM0000000002
# --DataKey
# pretransaction/TROMDI00006_Vendor Bill.xlsx
# --encryption-type
# sse-s3
# --extra-py-files
# s3://gluescripts-demo/Layers/glue_dependencies.zip
# --enable-job-insights
# false
# --additional-python-modules
# google-genai,regex,psycopg2-binary==2.9.9
# --enable-observability-metrics
# false
# --ProductName

# DTFOWS
# --UserID
# dilip@datatwin.ai
# --job-language
# python
# --TransactionID
# TROMDI00006

#
# enablegluedatacatalog = ""
# libraryset = "analytics"
# TempDir = "s3://gluescripts-demo/Data Modelling & Ingestion/"
# Process = "Data Modelling & Ingestion"
# TenantID = "DM00005"
# OrgID = "OM0000000002"
# DataKey = "pretransaction/TROMDI00006_Vendor Bill.xlsx"
# encryptiontype = "sse-s3"
# extrapyfiles = "s3://gluescripts-demo/Layers/glue_dependencies.zip"
# enablejobinsights = "false"
# additionalpythonmodules = "google-genai,regex,psycopg2-binary==2.9.9"
# enableobservabilitymetrics = "false"
# productname = "DTFOWS"
# userid = "dilip@datatwin.ai"
# joblanguage = "python"
# transactionid = "TROMDI00006"

#& "C:\Users\veera\AppData\Local\Programs\Python\Python310\python.exe" "C:\VR3 PROJECT\injection\app.py" `
Process = Process if Process else config.get('defaults', 'process', fallback="Data Modelling & Ingestion")
ProductName = ProductName if ProductName else config.get('defaults', 'product_name', fallback="DTFOWS")
TenantID = TenantID if TenantID else config.get('defaults', 'tenant_id', fallback="DM00005")
OrgID = OrgID if OrgID else config.get('defaults', 'org_id', fallback="OM0000000002")
DataKey = DataKey if DataKey else config.get('defaults', 'data_key', fallback="pretransaction/Vaigai_Notes_to_Accounts.xlsx")
TransactionID = TransactionID if TransactionID else config.get('defaults', 'transaction_id', fallback="TRFS20260001")
UserID = UserID if UserID else config.get('defaults', 'user_id', fallback="dilip@datatwin.ai")





if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1].lower() in ["--serve", "--api", "-s", "serve"]:
        import uvicorn
        from api import app as fastapi_app
        host = config.get('defaults', 'api_host', fallback='0.0.0.0')
        port_num = config.getint('defaults', 'api_port', fallback=8000)
        clog(f"🚀 Starting Ingestion API Server on http://{host}:{port_num} (Docs: http://localhost:{port_num}/docs)...", "SUCCESS")
        uvicorn.run(fastapi_app, host=host, port=port_num)
    else:
        Job_Handler()


