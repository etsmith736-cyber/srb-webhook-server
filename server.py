"""
GHL + Stripe → Google Sheets Webhook Receiver
===============================================
Receives events from Go High Level workflows and Stripe, writing
results to the "Sales Calls" tab in the SRB Master Spreadsheet.

Event types handled:
  1. appointment_created        → add/update a row (dedup by email)
  2. appointment_status         → update Showed (G) and Closed (H) columns
  3. opportunity_stage_update   → on "Won (Closed)": mark H=Closed,
                                   look up Stripe for I/J/K, or
                                   highlight row yellow if no data
                                 → on "Lost": mark H=No
  4. pipeline_lost              → mark H=No

Stripe webhook (POST /stripe-webhook):
  5. payment_intent.succeeded   → update I/J/K or append Unmatched
  6. invoice.payment_succeeded  → update I/J/K or append Unmatched
  7. charge.succeeded           → update I/J/K or append Unmatched

Authentication:
  - Google Sheets: service account credentials via GOOGLE_SERVICE_ACCOUNT_JSON env var
  - GHL API: token via GHL_TOKEN env var
  - Stripe: STRIPE_API_KEY and STRIPE_WEBHOOK_SECRET env vars

All sensitive values are read from environment variables — nothing is hardcoded.
"""

import base64
import hashlib
import hmac
import json
import logging
import os
import re
import sys
import time
import threading
from datetime import datetime, timezone, timedelta
from typing import Optional

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
import requests as http_requests
import uvicorn

# Google Sheets API
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

# ─── Configuration (from environment variables) ───────────────

SPREADSHEET_ID        = os.environ.get("SPREADSHEET_ID",        "143pCbA2rktBqI-t3EYUjZBiZNZv0i-WxuPobN9wKRW0")
GHL_TOKEN             = os.environ.get("GHL_TOKEN",             "")
GHL_LOCATION_ID       = os.environ.get("GHL_LOCATION_ID",       "n4rqgABEMiHBL5Ui84JV")
GHL_BASE_URL          = os.environ.get("GHL_BASE_URL",          "https://services.leadconnectorhq.com")
PORT                  = int(os.environ.get("PORT",              "8000"))
STRIPE_API_KEY        = os.environ.get("STRIPE_API_KEY",        "")
STRIPE_WEBHOOK_SECRET = os.environ.get("STRIPE_WEBHOOK_SECRET", "")
GOOGLE_SA_JSON        = os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON", "")

# Payments at or below this amount (AUD) are front-end products — the $7 VIP,
# $27 workshop upsells and similar — not coaching sales. They must never be
# written into the sales columns, because once Cash Collected holds a value the
# row is treated as sold and the real coaching payment is skipped.
FRONT_END_MAX_AUD     = float(os.environ.get("FRONT_END_MAX_AUD", "100"))

# Deposits (Sales Calls columns AI / AJ).
#
# Sofia sells a holding deposit (SCALE SCHOOL DEPOSIT, SCALE SCHOOL MASTERMIND
# DEPOSIT, and a $100 variant) that is NOT a sale: the program purchase follows
# days later. Writing a deposit into Cash Collected both invented a $250 "close"
# — skewing average cash and contracted revenue — and blocked the real purchase,
# because the payment path skips any row whose Cash Collected is already filled.
#
# Every deposit SKU carries the word DEPOSIT in its product name, so deposits are
# classified by NAME, never by amount: the $100 deposit is indistinguishable from
# a front-end product by price alone.
DEPOSIT_COL           = "AI"   # Deposit (AUD)
DEPOSIT_DATE_COL      = "AJ"   # Deposit Date
DEPOSIT_NAME_PATTERN  = re.compile(r"\bdeposits?\b", re.IGNORECASE)

# Zoom Server-to-Server OAuth
ZOOM_ACCOUNT_ID       = os.environ.get("ZOOM_ACCOUNT_ID",       "")
ZOOM_CLIENT_ID        = os.environ.get("ZOOM_CLIENT_ID",        "")
ZOOM_CLIENT_SECRET    = os.environ.get("ZOOM_CLIENT_SECRET",    "")
ZOOM_WEBINAR_ID       = os.environ.get("ZOOM_WEBINAR_ID",       "")
ZOOM_WEBINAR_ID_USA   = os.environ.get("ZOOM_WEBINAR_ID_USA",   "")
# Third webinar slot, e.g. a one-off UK session that runs alongside the USA one.
ZOOM_WEBINAR_ID_UK    = os.environ.get("ZOOM_WEBINAR_ID_UK",    "")
# GHL custom field "Zoom Webinar Join Link" (contact.zoom_webinar_join_link).
# New SRB sub-account id; the old CMM location used S2sPJyNTkufF8hwru7Wz.
GHL_CF_ZOOM_JOIN_LINK = os.environ.get("GHL_CF_ZOOM_JOIN_LINK", "bn0T9vt3MD6GaNQ2pnKr")

# Fathom (one or more signing secrets, comma-separated)
FATHOM_WEBHOOK_SECRETS_RAW = os.environ.get("FATHOM_WEBHOOK_SECRETS", "")
FATHOM_API_KEY             = os.environ.get("FATHOM_API_KEY", "")

import stripe
if STRIPE_API_KEY:
    stripe.api_key = STRIPE_API_KEY

# ─── GHL custom field IDs ─────────────────────────────────────
# SRB moved to a new GHL sub-account (sdOQfxcy44mNyqsTTXdP) week of 20 Oct 2026.
# Each entry is a tuple tried in order: new-location id first, then the old
# CMM-location id so contacts still living in the old account keep resolving.

CF_UTM_CALL          = ("E9RIv0CzJtuFShueQXBw", "PIP4Uqb6byKTtlkCdNru")
CF_UTM_STAGE         = ("SBLijBsiak5M3bQ2Uzjv", "sxqWZKll7NnqjOG0MKbd", "pbbiyB60QSfnuBZpop1f")  # new loc has utm_stage + utm_stage_
CF_UTM_SOURCE        = ("7NA4m6TvSNDeXJ6lPFQh", "hQrjQsnMLfIMD8eLTtAY")
CF_UTM_CAMPAIGN      = ("xyfCRADV3Gwgaos6x4pb",)   # First Touch fallback when attributionSource is empty
CF_UTM_CONTENT       = ("snp7lPN3AfwteoQQe3Gq",)
# "What is your current monthly revenue…" → column AB (SOB); f4WT… is the
# webinar-form "What stage of business are you at?" with the same buckets.
CF_MONTHLY_REVENUE   = ("ZkWQgJOniqezGyYggPJ6", "f4WTSN8ViNwPb251IXEh", "gutrh9bNDSIjw3ot4LUz")

# ─── Custom-field → Sales Calls column mapping ─────────────────
# Single source of truth: /admin/backfill-custom-fields iterates this list,
# and handle_appointment_created auto-populates all of them on new bookings.
# To add a new field: find its GHL id via /admin/list-custom-fields, then
# add one entry here — no other code changes needed. "id" may be a str or a
# tuple of ids tried in order (first non-empty value wins).
CUSTOM_FIELD_CONFIG = [
    {"id": ("7HwOWYsC5KrhqpZ0JyEJ", "bJX1pgq4BDyBmpFfaqBT", "OYoCcRD4FXKP5hsl4vge"), "column": "AA", "label": "Type"},
    {"id": CF_MONTHLY_REVENUE,                                                      "column": "AB", "label": "SOB"},
    {"id": ("Gbup1I5DFszwLoaZSjVp", "BNovfBpG64gmSqb72am5"),                         "column": "AC", "label": "Goal"},
    {"id": ("1mH6ajvqzx10UkH3rJz6", "XT6kirvh2gaxh3GB1Mqy"),                         "column": "AD", "label": "Roadblock"},
    {"id": ("RZObIlyUZmVZz0dG0HQl", "Wfau5h2I2bRmEQvbFDzB"),                         "column": "AE", "label": "Urgency"},
    {"id": ("6QDWwlBEOzdRufkgwTLh", "Q6WJRK90PcmIfbAups0u"),                         "column": "AF", "label": "Finances"},
    {"id": ("e214tzkuVIwb1B6RZahw", "aZB8aWmjOG37qSmmoN2z", "lePODdNwx3T9VPCx42v6"), "column": "AG", "label": "Socials"},
]

# ─── User ID → Name mapping ───────────────────────────────────

USER_MAP = {
    "nNREQ8LGK7my0DEGCenm": "Claudia Tomczyk",
    "YZfd4b5zbbQhpmTTBhPx": "Ethan Smith",
    "mcfag3Em0f7ZIIT0c98q": "Hello SRB",
    "ORFU36VD6SYSwafqzE4N": "Kelsey Horne",
    "mqwuyuRbWIp7A64l7twV": "Simone Lea",
    "Yio8In2ThZTJAAtagX3d": "Sofia Bernardi",
    "UUbR4IxnbflYaWe3jP9Y": "Swetashree Badu",
    "SUahnITFo9jHoijb8ReT": "Vada Rey-Matias",
    # Setters
    "Callum Elvin": "Callum Elvin",
    "Samuel Broadbent": "Samuel Broadbent",
}

# ─── Ad source keywords ───────────────────────────────────────

AD_SOURCES = {"META", "FACEBOOK", "INSTAGRAM", "GOOGLE", "TIKTOK", "YOUTUBE", "LINKEDIN"}

# ─── Status mapping for Showed column ────────────────────────

STATUS_MAP = {
    "showed":    "Showed",
    "no_show":   "No-Show",
    "noshow":    "No-Show",
    "no-show":   "No-Show",
    "cancelled": "Cancelled",
    "canceled":  "Cancelled",
}

# ─── Timezone ─────────────────────────────────────────────────

# Adelaide observes daylight saving (ACST +9:30 / ACDT +10:30). A fixed offset
# silently shifts every timestamp by 30 minutes and flips sign twice a year, which
# lands near-midnight events on the wrong calendar day. Use the real zone, and fall
# back to +9:30 only if the tz database is unavailable in the container.
try:
    from zoneinfo import ZoneInfo
    AEST = ZoneInfo("Australia/Adelaide")
except Exception:  # pragma: no cover
    AEST = timezone(timedelta(hours=9, minutes=30))

# ─── Column indices (0-based) ─────────────────────────────────

COL = {
    "Date Added":               0,
    "Appointment Time":         1,
    "First Name":               2,
    "Last Name":                3,
    "Email":                    4,
    "Phone":                    5,
    "Showed":                   6,
    "Closed":                   7,
    "Cash Collected (AUD)":     8,
    "Number of Payments":       9,
    "Contracted Revenue (AUD)": 10,
    "Lead Source":              11,
    "Call Source":              12,
    "Webinar ID":               13,
    "Stage":                    14,
    "Sales Rep":                15,
    "Notes":                    16,
    "Date of Purchase":         17,
}

TRIAGE_COL = {
    "Date Added":       0,   # A
    "Appointment Time": 1,   # B
    "First Name":       2,   # C
    "Last Name":        3,   # D
    "Email":            4,   # E
    "Phone":            5,   # F
    "Showed":           6,   # G
    "Roadmap Booked":   7,   # H
    "Lead Source":      8,   # I
    "Call Source":      9,   # J
    "Webinar ID":       10,  # K
    "Stage":            11,  # L
    "Setter":           12,  # M
    "Notes":            13,  # N
}

# ─── Logging ──────────────────────────────────────────────────

if not GHL_TOKEN:
    print(
        "CRITICAL: GHL_TOKEN is not set. The token is no longer hard-coded in this "
        "file (it was published in a public repo) — set it as an environment variable "
        "in Railway or every GoHighLevel lookup will fail.",
        file=sys.stderr,
    )

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("webhook")

# ─── Google Sheets Service ────────────────────────────────────

_sheets_service = None

def get_sheets_service():
    """Build and cache the Google Sheets API service using service account credentials."""
    global _sheets_service
    if _sheets_service is not None:
        return _sheets_service
    if not GOOGLE_SA_JSON:
        logger.error("GOOGLE_SERVICE_ACCOUNT_JSON env var is not set — cannot access Google Sheets")
        return None
    try:
        sa_info = json.loads(GOOGLE_SA_JSON)
        creds = service_account.Credentials.from_service_account_info(
            sa_info,
            scopes=["https://www.googleapis.com/auth/spreadsheets"],
        )
        _sheets_service = build("sheets", "v4", credentials=creds, cache_discovery=False)
        logger.info("Google Sheets service initialised successfully")
        return _sheets_service
    except Exception as e:
        logger.error(f"Failed to initialise Google Sheets service: {e}")
        return None

# ─── FastAPI App ──────────────────────────────────────────────

app = FastAPI(title="GHL + Stripe Webhook Receiver")

# ─── Payload Extraction Helpers ───────────────────────────────

def extract_field(body: dict, *keys: str, default: str = "") -> str:
    """
    Try multiple key names across the top-level body, a 'customData'
    sub-object, and a nested 'contact' sub-object. Returns the first
    non-empty string found, or `default`.
    """
    custom_data = body.get("customData", {}) or {}
    contact_obj = body.get("contact", {}) or {}
    for key in keys:
        for source in (body, custom_data, contact_obj):
            val = source.get(key)
            if val is not None and str(val).strip():
                return str(val).strip()
    return default


def extract_email_and_phone(body: dict) -> tuple:
    """Return (email, phone) for a GHL event, falling back to the contact API.

    Both are needed so row lookup can fall back to the phone number when the
    sheet's email is typo'd (see find_row_by_email).
    """
    email = extract_field(body, "email")
    phone = extract_field(body, "phone")
    if not (email and phone):
        contact_id = extract_field(body, "contact_id", "contactId", "contact.id")
        if contact_id:
            contact = ghl_get_contact(contact_id)
            email = email or str(contact.get("email") or "").strip()
            phone = phone or str(contact.get("phone") or "").strip()
    return email, phone


def extract_tags(body: dict) -> list[str]:
    """Extract contact tags from any location in the payload."""
    for source in (body, body.get("customData", {}) or {}, body.get("contact", {}) or {}):
        tags = source.get("tags")
        if tags and isinstance(tags, list):
            return [str(t).lower() for t in tags]
        if tags and isinstance(tags, str):
            return [t.strip().lower() for t in tags.split(",") if t.strip()]
    return []

# ─── Business Logic ───────────────────────────────────────────

def determine_lead_source(utm_source: str, tags: list[str]) -> str:
    if utm_source and utm_source.upper() in AD_SOURCES:
        return "Ad"
    for tag in tags:
        if "ad lead" in tag:
            return "Ad"
    return "Needs Review"


def determine_call_source(utm_call: str) -> str:
    return "Webinar" if utm_call else "Misc"

# ─── GHL API Helpers (fallback only) ──────────────────────────

def ghl_get_contact(contact_id: str) -> dict:
    """Fetch full contact details from GHL (used only when payload fields are absent)."""
    if not GHL_TOKEN:
        logger.warning("GHL_TOKEN not set — cannot perform API fallback lookup")
        return {}
    try:
        r = http_requests.get(
            f"{GHL_BASE_URL}/contacts/{contact_id}",
            headers={
                "Authorization": f"Bearer {GHL_TOKEN}",
                "Version": "2021-07-28",
                "Accept": "application/json",
            },
            timeout=10,
        )
        r.raise_for_status()
        return r.json().get("contact", {})
    except Exception as e:
        logger.error(f"Failed to fetch contact {contact_id}: {e}")
        return {}


def ghl_mark_latest_appointment_noshow(contact_id: str) -> tuple[bool, str]:
    """Set the underlying GHL appointment status to 'noshow' for a contact.

    Called from handle_pipeline_no_show so that even if a rep later moves the
    contact into Long Term Follow Up, the appointment record itself keeps its
    noshow status as the durable source of truth.

    Strategy: pick the most recently-STARTED appointment for the contact (any
    calendar). Sales calls, triage calls, workshops all get their own appt
    record, and by the time a rep marks 'No Show' pipeline stage the most
    recent past appointment is virtually always the one they no-showed.
    Returns (ok, message).
    """
    if not contact_id or not GHL_TOKEN:
        return False, "missing contact_id or GHL_TOKEN"
    headers = {
        "Authorization": f"Bearer {GHL_TOKEN}",
        "Version": "2021-07-28",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }
    # 1. List appointments for the contact. GHL v2's /contacts/{id}/appointments
    #    returns zero events without a date range, so we pass a generous window
    #    covering the last year and the next 6 months (in ms since epoch).
    from datetime import datetime, timezone, timedelta
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    start_ms = int((datetime.now(timezone.utc) - timedelta(days=365)).timestamp() * 1000)
    end_ms   = int((datetime.now(timezone.utc) + timedelta(days=180)).timestamp() * 1000)
    try:
        r = http_requests.get(
            f"{GHL_BASE_URL}/contacts/{contact_id}/appointments",
            params={"startTime": start_ms, "endTime": end_ms, "locationId": GHL_LOCATION_ID},
            headers=headers, timeout=15,
        )
        if r.status_code != 200:
            return False, f"list appointments HTTP {r.status_code}: {r.text[:200]}"
        events = (r.json() or {}).get("events") or (r.json() or {}).get("appointments") or []
    except Exception as e:
        return False, f"list appointments error: {e}"

    if not events:
        return False, "no appointments found for contact"

    # 2. Pick the most recent appointment (highest startTime that isn't in the future)
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)

    def parse_iso(s):
        """Parse a GHL appointment timestamp into an aware UTC-comparable datetime.

        GHL v2 returns `startTime` as a NAIVE local string ("2026-09-25 11:30:00",
        no offset, in the calendar's timezone). Comparing that to an aware `now`
        raises "can't compare offset-naive and offset-aware datetimes", which
        crashed this whole handler — and with it the pipeline No-Show webhook —
        on every single call. Naive values are therefore localised to the account
        timezone (Adelaide) before comparison.
        """
        try:
            parsed = datetime.fromisoformat(str(s).replace("Z", "+00:00"))
        except Exception:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=AEST)
        return parsed

    past_events = []
    for e in events:
        if not isinstance(e, dict):
            continue
        start = parse_iso(e.get("startTime") or e.get("start_time"))
        if not start:
            continue
        if start <= now:
            past_events.append((start, e))
    if not past_events:
        return False, "no past appointments to mark"
    past_events.sort(key=lambda t: t[0], reverse=True)
    target = past_events[0][1]
    event_id = target.get("id")
    if not event_id:
        return False, "target appointment missing id"

    # 3. PATCH the appointment status to noshow. GHL v2 endpoint:
    #    PUT /calendars/events/appointments/{eventId}
    try:
        r = http_requests.put(
            f"{GHL_BASE_URL}/calendars/events/appointments/{event_id}",
            headers=headers,
            json={"appointmentStatus": "noshow"},
            timeout=15,
        )
        if r.status_code in (200, 201, 204):
            return True, f"marked appointment {event_id} as noshow"
        return False, f"update HTTP {r.status_code}: {r.text[:200]}"
    except Exception as e:
        return False, f"update error: {e}"


def get_cf_value(contact: dict, field_id) -> str:
    """field_id may be a str or a tuple of ids tried in order."""
    return _extract_custom_field(contact, field_id)


def ghl_find_contact_by_email(email: str) -> dict:
    """
    Find a GHL contact by exact email. The duplicate-detection endpoint only
    returns a stripped-down contact object (no attribution), so we use it to
    locate the contact ID and then fetch the full contact via /contacts/{id}.
    Returns {} if not found or on error.
    """
    if not GHL_TOKEN or not email:
        return {}
    email_clean = email.strip().lower()
    contact_id = ""
    try:
        r = http_requests.get(
            f"{GHL_BASE_URL}/contacts/search/duplicate",
            params={"locationId": GHL_LOCATION_ID, "email": email_clean},
            headers={
                "Authorization": f"Bearer {GHL_TOKEN}",
                "Version": "2021-07-28",
                "Accept": "application/json",
            },
            timeout=10,
        )
        if r.status_code == 200:
            data = r.json() or {}
            contact_stub = data.get("contact") or {}
            contact_id = contact_stub.get("id", "")
        elif r.status_code != 404:
            logger.warning(f"GHL duplicate-search returned {r.status_code} for {email_clean}: {r.text[:200]}")
    except Exception as e:
        logger.warning(f"GHL duplicate-search failed for {email_clean}: {e}")

    if not contact_id:
        return {}

    # Now fetch the full contact (which includes attributionSource / lastAttributionSource)
    return ghl_get_contact(contact_id)


def ghl_find_contact_by_phone(phone: str) -> dict:
    """
    Find a GHL contact by phone number. Uses the duplicate-detection endpoint
    with a 'number' parameter (GHL's phone-lookup equivalent), tries the same
    number stripped of + and spaces if the first attempt fails. Returns {}
    if not found or on error.
    """
    if not GHL_TOKEN or not phone:
        return {}
    raw = phone.strip()
    variants = []
    # 1) as-is
    variants.append(raw)
    # 2) digits only (strip +, spaces, dashes, brackets)
    digits = "".join(c for c in raw if c.isdigit())
    if digits and digits not in variants:
        variants.append(digits)
    # 3) with leading + if digits-only found
    if digits:
        plus_form = "+" + digits
        if plus_form not in variants:
            variants.append(plus_form)

    contact_id = ""
    for candidate in variants:
        if not candidate:
            continue
        try:
            r = http_requests.get(
                f"{GHL_BASE_URL}/contacts/search/duplicate",
                params={"locationId": GHL_LOCATION_ID, "number": candidate},
                headers={
                    "Authorization": f"Bearer {GHL_TOKEN}",
                    "Version": "2021-07-28",
                    "Accept": "application/json",
                },
                timeout=10,
            )
            if r.status_code == 200:
                data = r.json() or {}
                contact_stub = data.get("contact") or {}
                contact_id = contact_stub.get("id", "")
                if contact_id:
                    break
            elif r.status_code != 404:
                logger.warning(f"GHL phone duplicate-search returned {r.status_code} for {candidate}: {r.text[:200]}")
        except Exception as e:
            logger.warning(f"GHL phone duplicate-search failed for {candidate}: {e}")

    if not contact_id:
        return {}
    return ghl_get_contact(contact_id)

# ─── Google Sheets Helpers ────────────────────────────────────

def sheets_read_all(tab: str = "Sales Calls", range_str: str = "A:R") -> list[list[str]]:
    """Read all data from the specified tab."""
    service = get_sheets_service()
    if not service:
        return []
    try:
        result = (
            service.spreadsheets()
            .values()
            .get(
                spreadsheetId=SPREADSHEET_ID,
                range=f"'{tab}'!{range_str}",
            )
            .execute()
        )
        return result.get("values", [])
    except HttpError as e:
        logger.error(f"Sheets read error for {tab}: {e}")
        return []
    except Exception as e:
        logger.error(f"Failed to read sheet {tab}: {e}")
        return []


def sheets_read_cell(row: int, col: str, tab: str = "Sales Calls") -> str:
    """Return the raw string value of a single cell, or '' if unreadable/empty."""
    service = get_sheets_service()
    if not service:
        return ""
    try:
        result = service.spreadsheets().values().get(
            spreadsheetId=SPREADSHEET_ID,
            range=f"'{tab}'!{col}{row}",
        ).execute()
        vals = result.get("values", [])
        return str(vals[0][0]).strip() if vals and vals[0] else ""
    except Exception as e:
        logger.warning(f"sheets_read_cell error at {tab}!{col}{row}: {e}")
        return ""


def phone_key(phone: str) -> str:
    """Last 9 digits of a phone number — the comparable part across formats
    (+61 4xx / 04xx / 61 4xx all reduce to the same key). Returns '' if the
    number has fewer than 9 digits."""
    digits = "".join(c for c in str(phone or "") if c.isdigit())
    return digits[-9:] if len(digits) >= 9 else ""


def find_row_by_email(
    email: str,
    tab: str = "Sales Calls",
    email_col_idx: int = None,
    phone: str = "",
) -> Optional[int]:
    """Return the 1-based row number for a contact in the given tab, or None.

    Matches on email first. If the email is not found and a `phone` is supplied,
    falls back to matching the last 9 digits of the Phone column — sheet rows are
    often typed by hand and carry email typos (gnail.com, oitlook.com), which used
    to make the webhook silently skip the row. The fallback only fires on a single
    unambiguous phone match, and always logs, so drift stays visible.
    """
    if email_col_idx is None:
        email_col_idx = COL["Email"] if tab == "Sales Calls" else TRIAGE_COL["Email"]

    range_str = "A:R" if tab == "Sales Calls" else "A:N"
    rows = sheets_read_all(tab, range_str)
    email_lower = email.strip().lower()
    for i, row in enumerate(rows):
        if i == 0:
            continue  # skip header
        if len(row) > email_col_idx and row[email_col_idx].strip().lower() == email_lower:
            return i + 1

    key = phone_key(phone)
    if not key:
        return None

    phone_col_idx = COL["Phone"] if tab == "Sales Calls" else TRIAGE_COL["Phone"]
    matches = [
        i + 1
        for i, row in enumerate(rows)
        if i > 0 and len(row) > phone_col_idx and phone_key(row[phone_col_idx]) == key
    ]
    if len(matches) == 1:
        row_num = matches[0]
        sheet_email = ""
        row = rows[row_num - 1]
        if len(row) > email_col_idx:
            sheet_email = row[email_col_idx].strip()
        logger.warning(
            f"PHONE FALLBACK: no {tab} row for {email_lower}; matched row {row_num} "
            f"on phone {key} (sheet email '{sheet_email}') — the sheet email looks wrong, fix it"
        )
        return row_num
    if len(matches) > 1:
        logger.warning(
            f"PHONE FALLBACK: no {tab} row for {email_lower} and phone {key} matches "
            f"{len(matches)} rows {matches} — ambiguous, not updating"
        )
    return None


def sheets_append_row(values: list[str], tab: str = "Sales Calls", value_input_option: str = "RAW"):
    """Append a new row to the specified tab."""
    service = get_sheets_service()
    if not service:
        logger.error("Cannot append row — Sheets service unavailable")
        return
    try:
        range_str = "A:R" if tab == "Sales Calls" else "A:N"
        service.spreadsheets().values().append(
            spreadsheetId=SPREADSHEET_ID,
            range=f"'{tab}'!{range_str}",
            valueInputOption=value_input_option,
            insertDataOption="INSERT_ROWS",
            body={"values": [values]},
        ).execute()
        logger.info(f"Row appended successfully to {tab}")
    except HttpError as e:
        logger.error(f"Sheets append error for {tab}: {e}")
    except Exception as e:
        logger.error(f"Failed to append row to {tab}: {e}")


MONEY_COLUMNS = ("I", "K")          # Cash Collected (AUD), Contracted Revenue (AUD)
CURRENCY_PATTERN = '"$"#,##0.00'
_sales_calls_sheet_id = None


def _get_sheet_id(tab: str = "Sales Calls"):
    """Resolve and cache the numeric sheetId for a tab (needed by batchUpdate)."""
    global _sales_calls_sheet_id
    if tab == "Sales Calls" and _sales_calls_sheet_id is not None:
        return _sales_calls_sheet_id
    service = get_sheets_service()
    if not service:
        return None
    meta = service.spreadsheets().get(spreadsheetId=SPREADSHEET_ID).execute()
    for s in meta.get("sheets", []):
        props = s.get("properties", {})
        if props.get("title") == tab:
            sheet_id = props.get("sheetId")
            if tab == "Sales Calls":
                _sales_calls_sheet_id = sheet_id
            return sheet_id
    return None


def ensure_currency_format(row_number: int, tab: str = "Sales Calls"):
    """Force the AUD currency number format onto the money cells (I and K) of a row.

    Rows created by values().append(insertDataOption="INSERT_ROWS") do NOT inherit
    the column's number format, so correct numeric values render as a bare `1000`
    instead of `$1,000.00`. Applying the format per row after every money write is
    the only thing that holds — a column-wide format gets bypassed by new rows.
    Display only: it never changes a stored value. Best effort, never raises.
    """
    if tab != "Sales Calls" or not row_number:
        return
    try:
        service = get_sheets_service()
        sheet_id = _get_sheet_id(tab)
        if not service or sheet_id is None:
            return
        row_index = int(row_number) - 1
        requests = [
            {
                "repeatCell": {
                    "range": {
                        "sheetId": sheet_id,
                        "startRowIndex": row_index,
                        "endRowIndex": row_index + 1,
                        "startColumnIndex": ord(col) - ord("A"),
                        "endColumnIndex": ord(col) - ord("A") + 1,
                    },
                    "cell": {
                        "userEnteredFormat": {
                            "numberFormat": {
                                "type": "CURRENCY",
                                "pattern": CURRENCY_PATTERN,
                            }
                        }
                    },
                    "fields": "userEnteredFormat.numberFormat",
                }
            }
            for col in MONEY_COLUMNS
        ]
        service.spreadsheets().batchUpdate(
            spreadsheetId=SPREADSHEET_ID, body={"requests": requests},
        ).execute()
        logger.info(f"Currency format applied to I{row_number}/K{row_number} in {tab}")
    except Exception as e:
        logger.error(f"Failed to apply currency format to row {row_number}: {e}")


def _touches_money(start_col: str, value_count: int) -> bool:
    """True if a write starting at start_col and spanning value_count columns
    covers column I or K."""
    try:
        start = ord(start_col.upper()) - ord("A")
    except (TypeError, ValueError):
        return False
    end = start + max(int(value_count), 1) - 1
    return any(start <= (ord(c) - ord("A")) <= end for c in MONEY_COLUMNS)


def _money_rows_in_updates(updates: list) -> list:
    """Row numbers touched by a batch write that covers column I or K.
    Ranges look like 'U10:X10', 'I42' or 'AI7:AJ7'."""
    rows = []
    for u in updates or []:
        rng = str(u.get("range", ""))
        cells = rng.split(":")
        parsed = []
        for cell in cells:
            m = re.match(r"^([A-Za-z]+)(\d+)$", cell.strip())
            if m:
                parsed.append((m.group(1).upper(), int(m.group(2))))
        if not parsed:
            continue
        start_col, row_number = parsed[0]
        end_col = parsed[-1][0] if len(parsed) > 1 else start_col
        if len(start_col) > 1 or len(end_col) > 1:
            # AA+ columns are never money columns
            if not any(len(c) == 1 for c in (start_col, end_col)):
                continue
        span = ord(end_col[-1]) - ord(start_col[-1]) + 1 if len(start_col) == 1 and len(end_col) == 1 else 1
        if len(start_col) == 1 and _touches_money(start_col, span) and row_number not in rows:
            rows.append(row_number)
    return rows


def sheets_update_row(row_number: int, values: list[str], tab: str = "Sales Calls", value_input_option: str = "RAW"):
    """Overwrite an existing row (1-based) in the specified tab."""
    service = get_sheets_service()
    if not service:
        logger.error("Cannot update row — Sheets service unavailable")
        return
    try:
        end_col = "R" if tab == "Sales Calls" else "N"
        service.spreadsheets().values().update(
            spreadsheetId=SPREADSHEET_ID,
            range=f"'{tab}'!A{row_number}:{end_col}{row_number}",
            valueInputOption=value_input_option,
            body={"values": [values]},
        ).execute()
        logger.info(f"Row {row_number} updated successfully in {tab}")
        if _touches_money("A", len(values)):
            ensure_currency_format(row_number, tab)
    except HttpError as e:
        logger.error(f"Sheets update error for {tab}: {e}")
    except Exception as e:
        logger.error(f"Failed to update row {row_number} in {tab}: {e}")


def sheets_update_cell(row_number: int, col_letter: str, value: str, tab: str = "Sales Calls", value_input_option: str = "RAW"):
    """Update a single cell in the specified tab."""
    service = get_sheets_service()
    if not service:
        logger.error("Cannot update cell — Sheets service unavailable")
        return
    try:
        service.spreadsheets().values().update(
            spreadsheetId=SPREADSHEET_ID,
            range=f"'{tab}'!{col_letter}{row_number}",
            valueInputOption=value_input_option,
            body={"values": [[value]]},
        ).execute()
        logger.info(f"Cell {col_letter}{row_number} updated to '{value}' in {tab}")
        if str(col_letter).upper() in MONEY_COLUMNS:
            ensure_currency_format(row_number, tab)
    except HttpError as e:
        logger.error(f"Sheets cell update error for {tab}: {e}")
    except Exception as e:
        logger.error(f"Failed to update cell {col_letter}{row_number} in {tab}: {e}")


def sheets_update_range(row_number: int, start_col: str, values: list, tab: str = "Sales Calls", value_input_option: str = "RAW"):
    """Update a contiguous horizontal range of cells in a single row with one API call."""
    service = get_sheets_service()
    if not service:
        logger.error("Cannot update range — Sheets service unavailable")
        return
    end_col = chr(ord(start_col) + len(values) - 1)
    try:
        service.spreadsheets().values().update(
            spreadsheetId=SPREADSHEET_ID,
            range=f"'{tab}'!{start_col}{row_number}:{end_col}{row_number}",
            valueInputOption=value_input_option,
            body={"values": [values]},
        ).execute()
        logger.info(f"Range {start_col}{row_number}:{end_col}{row_number} updated in {tab}")
        if _touches_money(start_col, len(values)):
            ensure_currency_format(row_number, tab)
    except HttpError as e:
        logger.error(f"Sheets range update error for {tab}: {e}")
    except Exception as e:
        logger.error(f"Failed to update range {start_col}{row_number}:{end_col}{row_number}: {e}")


def sheets_batch_update_ranges(updates: list, tab: str = "Sales Calls", value_input_option: str = "RAW") -> tuple[bool, str]:
    """
    Write multiple ranges to the same tab in a single API call.
    updates: list of {'range': 'U10:X10', 'values': [['a','b','c','d']]}
    Returns (success, error_message).
    """
    service = get_sheets_service()
    if not service:
        return False, "Sheets service unavailable"
    if not updates:
        return True, ""
    data = []
    for u in updates:
        data.append({
            "range": f"'{tab}'!{u['range']}",
            "values": u["values"],
        })
    try:
        result = service.spreadsheets().values().batchUpdate(
            spreadsheetId=SPREADSHEET_ID,
            body={"valueInputOption": value_input_option, "data": data},
        ).execute()
        total = result.get("totalUpdatedCells", 0)
        logger.info(f"Batch updated {len(data)} ranges in {tab}: {total} cells written")
        for row_number in _money_rows_in_updates(updates):
            ensure_currency_format(row_number, tab)
        return True, ""
    except HttpError as e:
        msg = f"Batch update HttpError for {tab}: {e}"
        logger.error(msg)
        return False, str(e)[:300]
    except Exception as e:
        msg = f"Batch update failed for {tab}: {e}"
        logger.error(msg)
        return False, str(e)[:300]


def _strip_currency_text(value: str) -> str:
    """Turn a display string like "$1,000.00" (or a stray leading apostrophe) back
    into a bare number string so USER_ENTERED stores it as a real number. Formulas
    and anything non-numeric are returned untouched."""
    v = str(value or "").strip()
    if not v or v.startswith("="):
        return v
    if v.startswith("'"):
        v = v[1:].strip()
    cleaned = v.replace("$", "").replace(",", "").replace(" ", "")
    try:
        float(cleaned)
        return cleaned
    except ValueError:
        return v


def deposit_product_name(event_type: str, data_object: dict) -> str:
    """Collect every product-name-ish string on a Stripe payment event.

    charge.succeeded and payment_intent.succeeded carry the ThriveCart product in
    `description` ("Purchase of SCALE SCHOOL MASTERMIND DEPOSIT ($250 AUD) via
    ThriveCart"); an invoice carries it on its line items instead.
    """
    parts = [
        data_object.get("description") or "",
        data_object.get("statement_descriptor") or "",
    ]
    lines = (data_object.get("lines") or {}).get("data") or []
    for line in lines:
        parts.append(line.get("description") or "")
        plan = line.get("plan") or {}
        parts.append(plan.get("nickname") or "")
    return " | ".join(p for p in parts if p)


def is_deposit_payment(product_name: str) -> bool:
    """True when the product is a holding deposit rather than a program sale."""
    return bool(DEPOSIT_NAME_PATTERN.search(product_name or ""))


# Column Z (Program). Values must match the sheet's existing four labels exactly.
PROGRAM_COL = "Z"
_PROGRAM_RULES = [
    (re.compile(r"\bBOARDROOM\b", re.IGNORECASE),          "Scale School Boardroom"),
    (re.compile(r"\bTIER\s*2\b", re.IGNORECASE),            "Scale School Tier 2"),
    (re.compile(r"\bFOUNDATIONS?\b", re.IGNORECASE),        "Scale School Foundations"),
    # Mastermind is sold as Tier 1 (Ethan's ruling, Oct 2026).
    (re.compile(r"\bTIER\s*1\b|\bMASTERMIND\b", re.IGNORECASE), "Scale School Tier 1"),
]


def program_from_product(product_name: str) -> str:
    """Map a ThriveCart/Stripe product string ("Purchase of SCALE SCHOOL MASTERMIND
    (Abeer) via ThriveCart") to the sheet's Program label. '' when the product is a
    deposit or not a recognised program (e.g. a 1:1 session) — never guess."""
    text = product_name or ""
    if not text or is_deposit_payment(text):
        return ""
    for pattern, label in _PROGRAM_RULES:
        if pattern.search(text):
            return label
    return ""


def record_program(row_number: int, product_name: str, tab: str = "Sales Calls") -> None:
    """Fill column Z from the product name if it is blank. Never overwrites a value a
    person has typed, and never raises — a failure here must not fail the webhook."""
    try:
        program = program_from_product(product_name)
        if not program:
            if product_name:
                logger.info(f"Program not derivable from '{product_name}' (row {row_number}) — Z left as is")
            return
        existing = sheets_read_cell(row_number, PROGRAM_COL, tab=tab)
        if existing:
            if existing != program:
                logger.info(f"Program {PROGRAM_COL}{row_number} already '{existing}' (product says '{program}') — not overwritten")
            return
        sheets_update_cell(row_number, PROGRAM_COL, program, tab=tab)
        logger.info(f"Program {PROGRAM_COL}{row_number} set to '{program}' from '{product_name}'")
    except Exception as e:
        logger.error(f"record_program failed for row {row_number}: {e}")


def read_deposit_aud(row_number: int, tab: str = "Sales Calls") -> float:
    """Deposit already logged on this row, in AUD. 0.0 when blank or unreadable."""
    raw = sheets_read_cell(row_number, DEPOSIT_COL, tab=tab)
    if not raw:
        return 0.0
    try:
        return float(_strip_currency_text(raw))
    except (ValueError, TypeError):
        logger.warning(f"Deposit cell {DEPOSIT_COL}{row_number} ('{raw}') is not a number — treating as 0")
        return 0.0


def record_deposit(row_number: int, amount_aud: float, paid_date: str, email: str = "") -> None:
    """Write a deposit to AI/AJ and nothing else.

    A deposit is never cash collected, never a payment count, never contracted
    revenue and never a date of purchase — those belong to the program purchase
    that may follow. An existing deposit is left alone so a duplicate charge
    cannot double it.
    """
    existing = sheets_read_cell(row_number, DEPOSIT_COL)
    if existing:
        logger.info(
            f"Deposit of {amount_aud:.2f} AUD for {email} at row {row_number} ignored — "
            f"{DEPOSIT_COL}{row_number} already holds '{existing}' (duplicate or second deposit)"
        )
        return
    # USER_ENTERED so the amount lands as a real number and the date as a real
    # date; RAW would store both as text and break every SUM and date filter.
    ok, err = sheets_batch_update_ranges(
        [{"range": f"{DEPOSIT_COL}{row_number}:{DEPOSIT_DATE_COL}{row_number}",
          "values": [[f"{amount_aud:.2f}", paid_date]]}],
        value_input_option="USER_ENTERED",
    )
    if ok:
        logger.info(
            f"Recorded deposit of {amount_aud:.2f} AUD ({paid_date}) for {email} at row {row_number} — "
            f"sales columns deliberately left empty"
        )
    else:
        logger.error(f"Failed to record deposit for {email} at row {row_number}: {err}")


def sheets_read_row_formulas(row_number: int, tab: str = "Sales Calls") -> list[str]:
    """Read one row with valueRenderOption=FORMULA, so existing formulas (e.g. =I2*J2
    in Contracted Revenue) come back as formulas instead of their computed values and
    can be written back intact."""
    service = get_sheets_service()
    if not service:
        return []
    end_col = "R" if tab == "Sales Calls" else "N"
    try:
        result = service.spreadsheets().values().get(
            spreadsheetId=SPREADSHEET_ID,
            range=f"'{tab}'!A{row_number}:{end_col}{row_number}",
            valueRenderOption="FORMULA",
        ).execute()
        values = result.get("values", [])
        return values[0] if values else []
    except Exception as e:
        logger.error(f"Failed to read row {row_number} formulas from {tab}: {e}")
        return []


def sheets_highlight_row(row_number: int, red: float, green: float, blue: float):
    """Highlight an entire row in the Sales Calls tab with the specified RGB color."""
    service = get_sheets_service()
    if not service:
        logger.error("Cannot highlight row — Sheets service unavailable")
        return
    try:
        sheet_metadata = service.spreadsheets().get(spreadsheetId=SPREADSHEET_ID).execute()
        sheets = sheet_metadata.get("sheets", [])
        sheet_id = None
        for s in sheets:
            if s.get("properties", {}).get("title") == "Sales Calls":
                sheet_id = s.get("properties", {}).get("sheetId")
                break
        if sheet_id is None:
            logger.error("Could not find sheet ID for 'Sales Calls' tab")
            return
        row_index = row_number - 1
        request = {
            "repeatCell": {
                "range": {
                    "sheetId": sheet_id,
                    "startRowIndex": row_index,
                    "endRowIndex": row_index + 1,
                },
                "cell": {
                    "userEnteredFormat": {
                        "backgroundColor": {"red": red, "green": green, "blue": blue}
                    }
                },
                "fields": "userEnteredFormat.backgroundColor",
            }
        }
        service.spreadsheets().batchUpdate(
            spreadsheetId=SPREADSHEET_ID,
            body={"requests": [request]},
        ).execute()
        logger.info(f"Row {row_number} highlighted successfully")
    except Exception as e:
        logger.error(f"Failed to highlight row {row_number}: {e}")

# ─── Fathom Helpers ───────────────────────────────────────────

def _fathom_secrets() -> list[str]:
    """Return all configured Fathom webhook signing secrets.

    Supports two formats simultaneously:
      1. FATHOM_WEBHOOK_SECRETS — single env var, comma-separated (legacy)
      2. FATHOM_WEBHOOK_SECRET_*  — individual env vars per Fathom account,
         e.g. FATHOM_WEBHOOK_SECRET_SOFIA, FATHOM_WEBHOOK_SECRET_CLAUDIA,
         or FATHOM_WEBHOOK_SECRET_1, FATHOM_WEBHOOK_SECRET_2 — anything
         after the underscore is fine.
    """
    secrets: list[str] = []
    raw_combined = os.environ.get("FATHOM_WEBHOOK_SECRETS", "")
    for s in raw_combined.split(","):
        s = s.strip()
        if s:
            secrets.append(s)
    for key, val in os.environ.items():
        if key.startswith("FATHOM_WEBHOOK_SECRET_"):
            s = (val or "").strip()
            if s:
                secrets.append(s)
    return secrets


def verify_fathom_signature(headers: dict, raw_body: bytes) -> tuple[bool, str]:
    """
    Verify a Standard Webhooks-style signature using any of the configured
    FATHOM_WEBHOOK_SECRETS. Returns (ok, reason).
    """
    webhook_id        = headers.get("webhook-id", "")
    webhook_timestamp = headers.get("webhook-timestamp", "")
    webhook_signature = headers.get("webhook-signature", "")

    if not (webhook_id and webhook_timestamp and webhook_signature):
        return False, "missing webhook headers"

    try:
        ts = int(webhook_timestamp)
    except ValueError:
        return False, "invalid timestamp"
    if abs(int(time.time()) - ts) > 300:
        return False, "timestamp outside 5-minute tolerance"

    signed_content = f"{webhook_id}.{webhook_timestamp}.".encode() + raw_body

    header_sigs: list[str] = []
    for part in webhook_signature.split(" "):
        if "," in part:
            ver, sig = part.split(",", 1)
            if ver.strip() == "v1" and sig.strip():
                header_sigs.append(sig.strip())
    if not header_sigs:
        return False, "no v1 signatures in header"

    secrets = _fathom_secrets()
    if not secrets:
        return False, "no FATHOM_WEBHOOK_SECRETS configured"

    for raw_secret in secrets:
        secret = raw_secret
        if secret.startswith("whsec_"):
            secret = secret[len("whsec_"):]
        try:
            key = base64.b64decode(secret)
        except Exception:
            continue
        computed = base64.b64encode(
            hmac.new(key, signed_content, hashlib.sha256).digest()
        ).decode()
        for sig in header_sigs:
            if hmac.compare_digest(computed, sig):
                return True, ""

    return False, "signature mismatch"


def extract_fathom_attendee(payload: dict) -> tuple[Optional[str], Optional[str]]:
    """
    Pick the external attendee from a Fathom payload. Prefers is_external=True;
    falls back to any invitee whose email != recorded_by email.
    Returns (name, email) or (None, None) if internal-only.
    """
    invitees = payload.get("calendar_invitees", []) or []
    recorded = (payload.get("recorded_by", {}) or {}).get("email", "") or ""
    recorded_lower = recorded.strip().lower()

    # Pass 1: explicit is_external=True
    for inv in invitees:
        if inv.get("is_external") is True:
            email = (inv.get("email") or "").strip()
            if email:
                return (inv.get("name") or "").strip(), email

    # Pass 2: any invitee whose email isn't the host
    for inv in invitees:
        email = (inv.get("email") or "").strip()
        if email and email.lower() != recorded_lower:
            return (inv.get("name") or "").strip(), email

    return None, None


def fathom_share_url_already_in_unmatched(share_url: str) -> bool:
    """Return True if the given share_url already exists in the 'Unmatched Fathom' tab."""
    rows = sheets_read_all(tab="Unmatched Fathom", range_str="A:C")
    for i, row in enumerate(rows):
        if i == 0:  # header
            continue
        if len(row) > 2 and row[2].strip() == share_url:
            return True
    return False


def fathom_sales_call_recording_value(row_number: int) -> str:
    """Return the current value of column S (Fathom Recording) for a given Sales Calls row."""
    service = get_sheets_service()
    if not service:
        return ""
    try:
        result = (
            service.spreadsheets()
            .values()
            .get(
                spreadsheetId=SPREADSHEET_ID,
                range=f"'Sales Calls'!S{row_number}",
            )
            .execute()
        )
        values = result.get("values", [])
        if values and values[0]:
            return str(values[0][0]).strip()
        return ""
    except Exception as e:
        logger.warning(f"Could not read S{row_number}: {e}")
        return ""

# ─── Event Handlers ───────────────────────────────────────────

def handle_opportunity_won(body: dict):
    """Handle an opportunity stage change to 'Won (Closed)'."""
    email, phone = extract_email_and_phone(body)
    if not email:
        logger.warning("No email found for opportunity won event — cannot locate row")
        return

    existing_row = find_row_by_email(email, phone=phone)
    if not existing_row:
        logger.warning(f"No row found for {email} / phone {phone} — cannot update Closed status")
        return

    # 1. Mark column G as "Showed" and column H as "Closed"
    sheets_update_cell(existing_row, "G", "Showed")
    sheets_update_cell(existing_row, "H", "Closed")
    logger.info(f"Updated Showed='Showed', Closed='Closed' for {email} at row {existing_row}")

    # 2. Check if I/J/K already have data (e.g. written by a prior Stripe webhook)
    all_rows = sheets_read_all()
    if existing_row - 1 < len(all_rows):
        existing = all_rows[existing_row - 1]
        cash_col = COL["Cash Collected (AUD)"]
        if len(existing) > cash_col and existing[cash_col].strip():
            logger.info(
                f"Stripe data already present for {email} (row {existing_row}) — "
                f"skipping Stripe lookup and highlight"
            )
            return

    # 3. Look up Stripe data
    if not STRIPE_API_KEY:
        logger.warning("STRIPE_API_KEY not set — skipping Stripe lookup, highlighting row yellow")
        sheets_highlight_row(existing_row, 1.0, 1.0, 0.0)
        return

    try:
        customers = stripe.Customer.search(query=f"email:'{email}'", limit=1)
        if not customers.data:
            logger.info(f"No Stripe customer found for {email} — highlighting row yellow")
            sheets_highlight_row(existing_row, 1.0, 1.0, 0.0)
            return

        customer_id = customers.data[0].id

        # Include trialing subscriptions — ThriveCart uses trialing status
        CANCELLED_STATUSES = {"canceled", "incomplete_expired"}
        subs = stripe.Subscription.list(customer=customer_id, limit=5)
        best_sub = next(
            (s for s in subs.data if s.get("status") not in CANCELLED_STATUSES),
            None,
        )

        amount_aud = 0.0
        num_payments = 1
        contracted_revenue_aud = 0.0
        found_data = False
        won_product_name = ""
        is_primary = True

        if best_sub:
            sub = best_sub
            currency = sub.currency
            exchange_rate = get_exchange_rate(currency, "AUD")
            payments, total_rev, is_primary = get_stripe_subscription_details(sub.id)
            initial_amount = 0.0
            for item in sub.get("items", {}).get("data", []):
                price = item.get("price", {})
                quantity = item.get("quantity", 1)
                unit_amount = price.get("unit_amount", 0) / 100.0
                initial_amount += unit_amount * quantity
            amount_aud = initial_amount * exchange_rate
            num_payments = payments
            contracted_revenue_aud = total_rev * exchange_rate
            found_data = True
            logger.info(f"Found subscription (status={sub.get('status')}) for {email} (primary_strategy={is_primary})")
        else:
            is_primary = False
            charges = stripe.Charge.list(customer=customer_id, limit=10)
            for charge in charges.data:
                if charge.status == "succeeded" and charge.paid:
                    currency = charge.currency
                    exchange_rate = get_exchange_rate(currency, "AUD")
                    charge_aud = (charge.amount / 100.0) * exchange_rate
                    # A deposit is not the sale either — it is recorded in AI/AJ by
                    # the payment webhook and must not become Cash Collected here.
                    if is_deposit_payment(charge.get("description") if isinstance(charge, dict) else getattr(charge, "description", "")):
                        logger.info(
                            f"Ignoring deposit charge of {charge_aud:.2f} AUD for {email} "
                            f"while looking for a coaching sale"
                        )
                        continue
                    # Skip front-end products ($7 VIP and similar): picking one up
                    # here records a $7 "sale" and then blocks the real coaching
                    # payment, because Cash Collected is no longer empty.
                    if charge_aud <= FRONT_END_MAX_AUD:
                        logger.info(
                            f"Ignoring front-end charge of {charge_aud:.2f} AUD for {email} "
                            f"while looking for a coaching sale"
                        )
                        continue
                    amount_aud = charge_aud
                    num_payments = 1
                    contracted_revenue_aud = amount_aud
                    won_product_name = (charge.get("description") if isinstance(charge, dict) else getattr(charge, "description", "")) or ""
                    found_data = True
                    logger.info(f"Found recent successful charge for {email} [fallback]")
                    break

        if found_data:
            sheets_update_range(
                existing_row, "I",
                [f"{amount_aud:.2f}", str(num_payments), f"{contracted_revenue_aud:.2f}"],
                value_input_option="USER_ENTERED",
            )
            logger.info(f"Updated financial data for {email} from Stripe lookup")
            record_program(existing_row, won_product_name)
            if not is_primary:
                logger.info(f"Fallback strategy used for {email} — highlighting row orange")
                sheets_highlight_row(existing_row, 1.0, 200 / 255, 100 / 255)
        else:
            logger.info(f"No active subscriptions or successful charges found for {email} — highlighting row yellow")
            sheets_highlight_row(existing_row, 1.0, 1.0, 0.0)

    except Exception as e:
        logger.error(f"Error during Stripe lookup for {email}: {e}")
        sheets_highlight_row(existing_row, 1.0, 1.0, 0.0)


def handle_pipeline_lost(body: dict):
    """Handle pipeline stage moved to Lost — update Closed column to No."""
    email, phone = extract_email_and_phone(body)
    if not email:
        logger.warning("No email found for pipeline_lost event — cannot locate row")
        return

    existing_row = find_row_by_email(email, phone=phone)
    if not existing_row:
        logger.warning(f"No row found for {email} / phone {phone} — cannot update pipeline stage")
        return

    sheets_update_cell(existing_row, "G", "Showed")
    sheets_update_cell(existing_row, "H", "No")
    logger.info(f"Updated Showed='Showed', Closed='No' for {email} at row {existing_row}")


def handle_pipeline_no_show(body: dict):
    """Handle pipeline stage change to No-Show — update G and H, and mark the
    underlying GHL appointment as 'noshow' so the record survives any future
    stage moves (e.g. rep bulk-moving No-Show → Long Term Follow Up)."""
    contact_id = extract_field(body, "contact_id", "contactId", "contact.id")
    email, phone = extract_email_and_phone(body)
    if not email:
        logger.warning("No email found — cannot update No-Show")
        return
    existing_row = find_row_by_email(email, phone=phone)
    if not existing_row:
        logger.warning(f"No row found for {email} / phone {phone} — cannot update No-Show")
        return
    sheets_update_cell(existing_row, "G", "No-Show")
    sheets_update_cell(existing_row, "H", "No-Show")
    logger.info(f"Pipeline No-Show: updated G='No-Show', H='No-Show' for {email} at row {existing_row}")

    # Also mark the underlying GHL appointment noshow so it's durable. This is a
    # best-effort side effect: the sheet is already written, so a failure here must
    # never turn the webhook into a 500 (GHL then marks the workflow action Failed
    # and retries it every few minutes, rewriting the same cells each time).
    if contact_id:
        try:
            ok, msg = ghl_mark_latest_appointment_noshow(contact_id)
        except Exception as e:  # pragma: no cover - defensive
            ok, msg = False, f"unexpected error: {e}"
        if ok:
            logger.info(f"GHL appointment noshow sync for {email}: {msg}")
        else:
            logger.warning(f"GHL appointment noshow sync failed for {email}: {msg}")


def handle_pipeline_decision_pending(body: dict):
    """Handle pipeline stage change to Showed - Decision Pending or Long Term Follow Up.

    Safeguard: if the row is currently marked 'No-Show', do NOT overwrite it.
    A rep moving an existing no-show into LTF/Decision-Pending shouldn't destroy
    the no-show record — the appointment truly didn't happen.
    """
    email, phone = extract_email_and_phone(body)
    if not email:
        logger.warning("No email found — cannot update Decision Pending")
        return
    existing_row = find_row_by_email(email, phone=phone)
    if not existing_row:
        logger.warning(f"No row found for {email} / phone {phone} — cannot update Decision Pending")
        return

    current_showed = sheets_read_cell(existing_row, "G")
    if current_showed in ("No-Show", "Cancelled"):
        logger.info(f"Pipeline Decision Pending guard: row {existing_row} for {email} is already '{current_showed}' — skipping G/H overwrite")
        return

    sheets_update_cell(existing_row, "G", "Showed")
    sheets_update_cell(existing_row, "H", "Maybe")
    logger.info(f"Pipeline Decision Pending: updated G='Showed', H='Maybe' for {email} at row {existing_row}")


def handle_pipeline_cancelled(body: dict):
    """Handle pipeline stage change to Cancelled — update G and H in Sales Calls."""
    email, phone = extract_email_and_phone(body)
    if not email:
        logger.warning("No email found — cannot update Cancelled")
        return
    existing_row = find_row_by_email(email, phone=phone)
    if not existing_row:
        logger.warning(f"No row found for {email} / phone {phone} — cannot update Cancelled")
        return
    sheets_update_cell(existing_row, "G", "Cancelled")
    sheets_update_cell(existing_row, "H", "Cancelled")
    logger.info(f"Pipeline Cancelled: updated G='Cancelled', H='Cancelled' for {email} at row {existing_row}")


def handle_appointment_created(body: dict):
    """Handle a new appointment booking — add or update a row."""
    first_name = extract_field(body, "first_name", "firstName")
    last_name  = extract_field(body, "last_name",  "lastName")
    email      = extract_field(body, "email")
    phone      = extract_field(body, "phone")
    utm_call   = extract_field(body, "utm_call")
    utm_stage  = extract_field(body, "utm_stage")
    utm_source = extract_field(body, "utm_source")
    tags       = extract_tags(body)

    start_time_str = extract_field(
        body, "appointment_start", "startTime", "start_time", "appointmentStartTime",
    )
    # Also check inside nested calendar object (GHL standard payload)
    calendar_obj = body.get("calendar", {}) or {}
    if not start_time_str:
        start_time_str = str(calendar_obj.get("startTime", ""))

    assigned_user = extract_field(
        body, "assigned_user", "assignedUserId", "assigned_user_id",
        "assignedUser", "calendarOwnerId",
    )
    contact_id = extract_field(body, "contact_id", "contactId", "contact.id")

    contact = None
    # Fallback to GHL API if email is missing
    if not email and contact_id:
        logger.info(f"Email not in payload — falling back to GHL API for contact {contact_id}")
        contact = ghl_get_contact(contact_id)
        if contact:
            first_name  = first_name  or contact.get("firstName", "")
            last_name   = last_name   or contact.get("lastName",  "")
            email       = email       or contact.get("email",     "")
            phone       = phone       or contact.get("phone",     "")
            utm_call    = utm_call    or get_cf_value(contact, CF_UTM_CALL)
            utm_stage   = utm_stage   or get_cf_value(contact, CF_UTM_STAGE)
            utm_source  = utm_source  or get_cf_value(contact, CF_UTM_SOURCE)
            tags        = tags        or [t.lower() for t in contact.get("tags", [])]

    if not email:
        logger.warning("No email found in payload or GHL API — skipping")
        return

    # Fetch full GHL contact (with attribution) if we don't already have it,
    # so we can populate First/Last Touch Campaign/Ad in columns U–X.
    if contact is None:
        if contact_id:
            contact = ghl_get_contact(contact_id)
        else:
            contact = ghl_find_contact_by_email(email)

    ft_campaign, ft_ad = "", ""
    lt_campaign, lt_ad = "", ""
    # Values to write from CUSTOM_FIELD_CONFIG, keyed by target sheet column
    custom_field_writes = {}
    if contact:
        ft_campaign, ft_ad = _extract_attribution_fields(contact.get("attributionSource", {}) or {})
        lt_campaign, lt_ad = _extract_attribution_fields(contact.get("lastAttributionSource", {}) or {})
        # Imported contacts (new sub-account) have no attributionSource; fall
        # back to the utm_campaign / utm_content custom fields set by the form.
        if not ft_campaign:
            ft_campaign = get_cf_value(contact, CF_UTM_CAMPAIGN).upper()
        if not ft_ad:
            ft_ad = get_cf_value(contact, CF_UTM_CONTENT).upper()
        for cf in CUSTOM_FIELD_CONFIG:
            val = _extract_custom_field(contact, cf["id"])
            if val:
                custom_field_writes[cf["column"]] = val

    # Country is derived from phone country code prefix (more reliable than
    # GHL's country field, which defaults to the location's country).
    country = _country_from_phone(phone)

    now_aest    = datetime.now(AEST)
    date_booked = now_aest.strftime("%Y-%m-%d")

    date_of_call = ""
    if start_time_str:
        try:
            s = str(start_time_str).strip()
            # Try ISO format first (e.g. 2026-03-27T07:30:00+00:00 or 2026-03-27T07:30:00Z)
            clean = s.replace("Z", "+00:00")
            dt = datetime.fromisoformat(clean)
            date_of_call = dt.astimezone(AEST).strftime("%Y-%m-%d")
        except Exception:
            try:
                # Try human-readable GHL format: "Friday, 27 March 2026 5:30 PM"
                # Strip day-of-week prefix if present
                if ", " in s:
                    s = s.split(", ", 1)[1]
                # Try common human-readable patterns
                for fmt in ("%d %B %Y %I:%M %p", "%d %B %Y", "%B %d, %Y %I:%M %p", "%B %d, %Y"):
                    try:
                        dt = datetime.strptime(s, fmt)
                        date_of_call = dt.strftime("%Y-%m-%d")
                        break
                    except ValueError:
                        continue
            except Exception:
                pass
        if not date_of_call:
            # Last resort: take first 10 chars if it looks like a date
            date_of_call = str(start_time_str)[:10]

    lead_source = determine_lead_source(utm_source, tags)
    call_source = determine_call_source(utm_call)

    # Sales Rep — try calendar title first, then assigned_user lookup
    sales_rep = ""
    cal_title = calendar_obj.get("title", "")
    if cal_title and " and " in cal_title:
        after_and = cal_title.split(" and ")[-1].strip()
        if after_and:
            sales_rep = after_and
    if not sales_rep:
        sales_rep = USER_MAP.get(assigned_user, assigned_user)

    logger.info(
        f"Processing appointment_created: email={email} | lead_source={lead_source} | "
        f"call_source={call_source} | utm_call={utm_call} | utm_stage={utm_stage} | "
        f"sales_rep={sales_rep} | date_of_call={date_of_call}"
    )

    row = [
        date_booked,    # A: Date Added
        date_of_call,   # B: Appointment Time
        first_name,     # C: First Name
        last_name,      # D: Last Name
        email,          # E: Email
        phone,          # F: Phone
        "",             # G: Showed
        "",             # H: Closed
        "",             # I: Cash Collected (AUD)
        "",             # J: Number of Payments
        "",             # K: Contracted Revenue (AUD)
        lead_source,    # L: Lead Source
        call_source,    # M: Call Source
        utm_call,       # N: Webinar ID
        utm_stage,      # O: Stage
        sales_rep,      # P: Sales Rep
        "",             # Q: Notes
        "",             # R: Date of Purchase
    ]

    existing_row = find_row_by_email(email)
    if existing_row:
        logger.info(f"Duplicate found at row {existing_row} for {email} — updating (reschedule)")
        # Read with FORMULA rendering so a preserved "=I2*J2" in Contracted Revenue
        # survives the reschedule instead of being flattened into its displayed text.
        old = sheets_read_row_formulas(existing_row)
        if old:
            for preserve_col in [
                "Showed", "Closed", "Cash Collected (AUD)",
                "Number of Payments", "Contracted Revenue (AUD)", "Notes", "Date of Purchase",
            ]:
                idx = COL[preserve_col]
                if idx < len(old) and str(old[idx]).strip():
                    row[idx] = str(old[idx])
        sheets_update_row(existing_row, row)
        target_row = existing_row
    else:
        logger.info(f"New contact {email} — appending row")
        sheets_append_row(row)
        target_row = find_row_by_email(email)
        # A row created by append(insertDataOption="INSERT_ROWS") inherits no number
        # format, so stamp the money columns straight away — even while they are still
        # empty — and any later money write lands already formatted.
        if target_row:
            ensure_currency_format(target_row)

    # The row itself is written RAW because USER_ENTERED strips the leading "+" from
    # phone numbers. Re-write only the date and money columns with USER_ENTERED so
    # they land as real dates/numbers rather than left-aligned text.
    if target_row:
        sheets_update_range(
            target_row, "A", [date_booked, date_of_call],
            value_input_option="USER_ENTERED",
        )
        money = [
            _strip_currency_text(row[COL["Cash Collected (AUD)"]]),
            _strip_currency_text(row[COL["Number of Payments"]]),
            _strip_currency_text(row[COL["Contracted Revenue (AUD)"]]),
        ]
        if any(money):
            sheets_update_range(
                target_row, "I", money, value_input_option="USER_ENTERED",
            )
        date_of_purchase = _strip_currency_text(row[COL["Date of Purchase"]])
        if date_of_purchase:
            sheets_update_cell(
                target_row, "R", date_of_purchase, value_input_option="USER_ENTERED",
            )

    # Column T self-links the Fathom recording for this contact. The recordings land
    # in the "All Fathom Recordings" tab via Zapier from Sofia's Fathom team account,
    # so the sheet can resolve the link itself — exact email first, then a wildcard
    # match to catch rows whose Fathom entry holds two comma-separated emails.
    # Written per row because appended rows are created one at a time.
    if target_row:
        fathom_lookup = (
            f'=IF($E{target_row}="","",'
            f"IFERROR(VLOOKUP($E{target_row},'All Fathom Recordings'!$B$2:$C$1000,2,FALSE),"
            f'IFERROR(VLOOKUP("*"&$E{target_row}&"*",'
            f"'All Fathom Recordings'!$B$2:$C$1000,2,FALSE),\"\")))"
        )
        sheets_update_cell(
            target_row, "T", fathom_lookup, value_input_option="USER_ENTERED",
        )

    # Write First/Last Touch Campaign + Ad to U:X if GHL had attribution data.
    # If GHL has nothing, leave U:X alone (preserves any existing values on reschedule;
    # leaves blank on new appends — matches user-chosen "skip" behaviour).
    if target_row and any([ft_campaign, ft_ad, lt_campaign, lt_ad]):
        sheets_update_range(
            target_row, "U",
            [ft_campaign, ft_ad, lt_campaign, lt_ad],
            tab="Sales Calls",
        )
        logger.info(
            f"Wrote attribution to Sales Calls U{target_row}:X{target_row} for {email}"
        )
    elif target_row:
        logger.info(
            f"No GHL attribution available for {email} — leaving U:X blank/unchanged"
        )

    # Write Country to Y if GHL had country data. Same skip-if-empty rule.
    if target_row and country:
        sheets_update_cell(target_row, "Y", country, tab="Sales Calls")
        logger.info(f"Wrote country '{country}' to Sales Calls Y{target_row} for {email}")
    elif target_row:
        logger.info(f"No country in GHL for {email} — leaving Y blank/unchanged")

    # Write every configured custom field (SOB, Goal, Roadblock, etc.) to its
    # target column. Skip empties so we don't overwrite existing values with blanks.
    if target_row and custom_field_writes:
        for column, value in custom_field_writes.items():
            sheets_update_cell(target_row, column, value, tab="Sales Calls")
            logger.info(f"Wrote custom field to Sales Calls {column}{target_row} for {email}: {value[:60]!r}")
    elif target_row:
        logger.info(f"No custom-field values pulled from GHL for {email} — leaving AA:AF unchanged")


def handle_appointment_status(body: dict):
    """Handle an appointment status update — update Showed (G) and Closed (H) columns."""
    contact_id = extract_field(body, "contact_id", "contactId", "contact.id")
    status = extract_field(
        body, "status", "appointmentStatus", "appointment_status",
    ).lower()

    # Also check inside nested appointment/calendar objects
    appt = body.get("appointment", {}) or {}
    cal  = body.get("calendar", {}) or {}
    if not status:
        status = (
            appt.get("appointmentStatus") or
            appt.get("status") or
            cal.get("appoinmentStatus") or   # GHL typo "appoinment"
            cal.get("status") or
            ""
        ).lower()
    if not contact_id:
        contact_id = appt.get("contactId", "")

    showed_value = STATUS_MAP.get(status)
    if not showed_value:
        logger.info(f"Status '{status}' not in STATUS_MAP — ignoring")
        return

    email, phone = extract_email_and_phone(body)
    if not email:
        logger.warning("No email found — cannot locate row to update")
        return

    existing_row = find_row_by_email(email, phone=phone)
    if not existing_row:
        logger.warning(f"No row found for {email} / phone {phone} — cannot update Showed")
        return

    # Update Showed column (G) always
    sheets_update_cell(existing_row, "G", showed_value)
    logger.info(f"Updated Showed to '{showed_value}' for {email} at row {existing_row}")

    # Also update Closed column (H) based on status
    if showed_value in ("Cancelled", "No-Show"):
        sheets_update_cell(existing_row, "H", showed_value)
        logger.info(f"Updated Closed to '{showed_value}' for {email} at row {existing_row}")
    elif showed_value == "Showed":
        sheets_update_cell(existing_row, "H", "Maybe")
        logger.info(f"Updated Closed to 'Maybe' for {email} at row {existing_row}")

# ─── Stripe Helpers ─────────────────────────────────────────────

def get_exchange_rate(from_currency: str, to_currency: str = "AUD") -> float:
    """Fetch exchange rate using a free API. Fallback to 1.0 if it fails."""
    from_currency = from_currency.upper()
    to_currency = to_currency.upper()
    if from_currency == to_currency:
        return 1.0
    try:
        r = http_requests.get(f"https://open.er-api.com/v6/latest/{from_currency}", timeout=5)
        r.raise_for_status()
        data = r.json()
        rate = data.get("rates", {}).get(to_currency)
        if rate:
            return float(rate)
    except Exception as e:
        logger.error(f"Failed to fetch exchange rate for {from_currency} to {to_currency}: {e}")
    return 1.0


def get_stripe_subscription_details(subscription_id: str) -> tuple:
    """
    Fetch subscription details from Stripe.
    Returns (number_of_payments, total_contracted_revenue_in_original_currency, is_primary_strategy).
    is_primary_strategy is True only when Strategy 0 (tc_fixed_rebills) was used.

    Strategy priority order:
    0. ThriveCart metadata 'tc_fixed_rebills'  → is_primary_strategy=True
         total_payments = int(tc_fixed_rebills) + 1  (rebills after initial payment)
    1. SubscriptionSchedule phases (iterations sum)  → is_primary_strategy=False
    2. Generic metadata field 'total_payments'        → is_primary_strategy=False
    3. cancel_at vs billing_cycle_anchor estimate     → is_primary_strategy=False
    4. ThriveCart product name parsing                → is_primary_strategy=False
    5. Default: 1 payment at the Stripe per-cycle amount → is_primary_strategy=False
    """
    import re as _re
    if not STRIPE_API_KEY or not subscription_id:
        return 1, 0.0, False
    try:
        sub = stripe.Subscription.retrieve(subscription_id, expand=["schedule"])
        metadata = sub.get("metadata", {}) or {}

        per_cycle_amount = 0.0
        for item in sub.get("items", {}).get("data", []):
            price = item.get("price", {})
            quantity = item.get("quantity", 1)
            unit_amount = price.get("unit_amount", 0) / 100.0
            per_cycle_amount += unit_amount * quantity

        # --- Strategy 0: ThriveCart tc_fixed_rebills metadata (PRIMARY) ---
        tc_rebills_raw = metadata.get("tc_fixed_rebills")
        if tc_rebills_raw is not None:
            try:
                tc_rebills = int(tc_rebills_raw)
                num_payments = tc_rebills + 1
                total_amount = per_cycle_amount * num_payments
                logger.info(
                    f"Subscription {subscription_id}: {num_payments} payments "
                    f"via tc_fixed_rebills={tc_rebills} [primary strategy]"
                )
                return num_payments, total_amount, True
            except (ValueError, TypeError):
                logger.warning(
                    f"Subscription {subscription_id}: could not parse "
                    f"tc_fixed_rebills='{tc_rebills_raw}'"
                )

        # --- Strategy 1: SubscriptionSchedule phases ---
        schedule = sub.get("schedule")
        if schedule and isinstance(schedule, dict):
            phases = schedule.get("phases", [])
            if phases:
                total_iterations = sum(p.get("iterations", 1) for p in phases)
                if total_iterations > 1:
                    total_amount = per_cycle_amount * total_iterations
                    logger.info(
                        f"Subscription {subscription_id}: {total_iterations} payments via schedule [fallback]"
                    )
                    return total_iterations, total_amount, False

        # --- Strategy 2: generic metadata['total_payments'] ---
        meta_total = metadata.get("total_payments")
        if meta_total:
            try:
                num_payments = int(meta_total)
                total_amount = per_cycle_amount * num_payments
                logger.info(
                    f"Subscription {subscription_id}: {num_payments} payments via metadata [fallback]"
                )
                return num_payments, total_amount, False
            except (ValueError, TypeError):
                pass

        # --- Strategy 3: cancel_at vs billing_cycle_anchor ---
        cancel_at = sub.get("cancel_at")
        billing_anchor = sub.get("billing_cycle_anchor")
        price_data = sub.get("items", {}).get("data", [{}])[0].get("price", {})
        interval = price_data.get("recurring", {}).get("interval", "month")
        interval_count = price_data.get("recurring", {}).get("interval_count", 1)
        if cancel_at and billing_anchor:
            from datetime import datetime as _dt
            start_dt = _dt.utcfromtimestamp(billing_anchor)
            end_dt   = _dt.utcfromtimestamp(cancel_at)
            delta_days = (end_dt - start_dt).days
            if interval == "day":
                cycles = delta_days / interval_count
            elif interval == "week":
                cycles = delta_days / (7 * interval_count)
            elif interval == "month":
                cycles = delta_days / (30.44 * interval_count)
            elif interval == "year":
                cycles = delta_days / (365.25 * interval_count)
            else:
                cycles = 1
            num_payments = max(1, round(cycles))
            total_amount = per_cycle_amount * num_payments
            logger.info(
                f"Subscription {subscription_id}: {num_payments} payments via cancel_at estimate [fallback]"
            )
            return num_payments, total_amount, False

        # --- Strategy 4: ThriveCart product name parsing ---
        # ThriveCart encodes the plan in the Stripe *price ID*, e.g.
        #   thrivecart-20196-product-572-100000-month-aud11rebills
        # On this account price.nickname is null on every price, so the previous
        # version of this strategy (nickname / product / metadata only) could never
        # match and every plan without tc_fixed_rebills fell through to "1 payment".
        # Search the price ID first, then the older sources, and accept any currency
        # code — GBP plans (…gbp11rebills) were also being missed.
        items_data = sub.get("items", {}).get("data", [])
        candidates = []
        if items_data:
            price_obj = items_data[0].get("price", {}) or {}
            candidates.append(price_obj.get("id", ""))
            product = price_obj.get("product")
            candidates.append(product if isinstance(product, str) else "")
            candidates.append(price_obj.get("nickname", "") or "")
        candidates.append(metadata.get("tc_product_name", "") or "")
        candidates.append(metadata.get("product_name", "") or "")

        tc_name_match = None
        product_name = ""
        for candidate in candidates:
            if not candidate:
                continue
            tc_name_match = _re.search(
                r"thrivecart-[\w-]+?-(?P<cents>\d+)-(?:\w+?)-(?P<currency>[a-z]{3})(?P<rebills>\d+)rebills",
                str(candidate),
                _re.IGNORECASE,
            )
            if tc_name_match:
                product_name = candidate
                break
        if tc_name_match:
            try:
                name_amount = int(tc_name_match.group("cents")) / 100.0
                name_rebills = int(tc_name_match.group("rebills"))
                num_payments = name_rebills + 1
                effective_amount = name_amount if per_cycle_amount == 0.0 else per_cycle_amount
                total_amount = effective_amount * num_payments
                logger.info(
                    f"Subscription {subscription_id}: {num_payments} payments via "
                    f"ThriveCart plan string {product_name!r} (amount={effective_amount}) [fallback]"
                )
                return num_payments, total_amount, False
            except (ValueError, TypeError) as e:
                logger.warning(f"Subscription {subscription_id}: ThriveCart name parse failed: {e}")

        # --- Strategy 5: default — single payment ---
        logger.info(f"Subscription {subscription_id}: defaulting to 1 payment [fallback]")
        return 1, per_cycle_amount, False

    except Exception as e:
        logger.error(f"Failed to fetch Stripe subscription {subscription_id}: {e}")
        return 1, 0.0, False


def find_plan_subscription_for_charge(
    customer_id: str,
    amount_paid: float,
    currency: str,
    charge_created: int,
) -> Optional[str]:
    """
    Find the payment plan behind a bare charge.

    ThriveCart takes the first instalment of a payment plan as a plain charge
    with no invoice attached, so the webhook payload carries no subscription and
    the payment used to be recorded as "1 payment" at the amount paid. The plan
    does exist on the customer, so look it up there.

    Matching is deliberately strict — same currency, per-cycle amount equal to
    the amount just paid, and created within SUB_MATCH_WINDOW_SECONDS of the
    charge — so an older or unrelated plan on a returning customer is never
    attached to a new sale. Returns None when there is no convincing match, in
    which case the caller correctly records a single payment (a real pay-in-full
    or a deposit).
    """
    SUB_MATCH_WINDOW_SECONDS = 3 * 24 * 60 * 60
    CANCELLED_STATUSES = {"canceled", "incomplete_expired"}

    if not STRIPE_API_KEY or not customer_id or amount_paid <= 0:
        return None

    try:
        subs = stripe.Subscription.list(customer=customer_id, status="all", limit=20)
    except Exception as e:
        logger.warning(f"Could not list subscriptions for {customer_id}: {e}")
        return None

    best_id = None
    best_gap = None
    for sub in subs.data:
        if sub.get("status") in CANCELLED_STATUSES:
            continue
        if (sub.get("currency") or "").lower() != (currency or "").lower():
            continue

        per_cycle = 0.0
        for item in sub.get("items", {}).get("data", []):
            price = item.get("price", {}) or {}
            per_cycle += (price.get("unit_amount", 0) / 100.0) * item.get("quantity", 1)
        if abs(per_cycle - amount_paid) > 0.01:
            continue

        gap = abs(int(sub.get("created", 0)) - int(charge_created or 0))
        if gap > SUB_MATCH_WINDOW_SECONDS:
            continue
        if best_gap is None or gap < best_gap:
            best_id, best_gap = sub.get("id"), gap

    if best_id:
        logger.info(
            f"Matched charge of {amount_paid:.2f} {currency.upper()} to plan {best_id} "
            f"for customer {customer_id} (created {best_gap}s apart)"
        )
    return best_id


def handle_stripe_payment(event: dict):
    """Process a successful Stripe payment."""
    data_object = event["data"]["object"]
    event_type  = event["type"]

    customer_email  = ""
    amount_paid     = 0.0
    currency        = "aud"
    # Use Stripe's event creation timestamp for the actual purchase date
    stripe_created = data_object.get("created", 0)
    if stripe_created:
        payment_date = datetime.fromtimestamp(stripe_created, tz=AEST).strftime("%Y-%m-%d")
    else:
        payment_date = datetime.now(AEST).strftime("%Y-%m-%d")
    stripe_payment_id = data_object.get("id", "")
    subscription_id = None

    if event_type == "payment_intent.succeeded":
        customer_email = data_object.get("receipt_email")
        amount_paid    = data_object.get("amount_received", 0) / 100.0
        currency       = data_object.get("currency", "aud")
        if not customer_email and data_object.get("customer"):
            try:
                customer = stripe.Customer.retrieve(data_object["customer"])
                customer_email = customer.get("email")
            except Exception:
                pass
    elif event_type == "invoice.payment_succeeded":
        customer_email  = data_object.get("customer_email")
        amount_paid     = data_object.get("amount_paid", 0) / 100.0
        currency        = data_object.get("currency", "aud")
        subscription_id = data_object.get("subscription")
    elif event_type == "charge.succeeded":
        customer_email = (
            data_object.get("billing_details", {}).get("email") or
            data_object.get("receipt_email")
        )
        amount_paid = data_object.get("amount", 0) / 100.0
        currency    = data_object.get("currency", "aud")

    if not customer_email:
        logger.warning(f"Stripe event {event_type} missing customer email. ID: {stripe_payment_id}")
        return

    exchange_rate = get_exchange_rate(currency, "AUD")
    amount_aud    = amount_paid * exchange_rate

    # Deposits are classified by product name and handled before anything else.
    # They are not sales, and the $100 deposit would otherwise be swallowed by the
    # front-end filter below.
    product_name = deposit_product_name(event_type, data_object)
    if is_deposit_payment(product_name):
        deposit_row = find_row_by_email(customer_email)
        if deposit_row:
            record_deposit(deposit_row, amount_aud, payment_date, customer_email)
        else:
            logger.info(
                f"Deposit of {amount_aud:.2f} AUD from {customer_email} has no Sales Calls row "
                f"('{product_name}'). ID: {stripe_payment_id}"
            )
        return

    # Front-end products ($7 VIP and similar) are not coaching sales. Writing one
    # into Cash Collected marks the row as sold and permanently blocks the real
    # coaching payment from ever being recorded.
    if amount_aud <= FRONT_END_MAX_AUD:
        logger.info(
            f"Ignoring front-end payment of {amount_aud:.2f} AUD from {customer_email} "
            f"(<= FRONT_END_MAX_AUD={FRONT_END_MAX_AUD:.2f}) — not a coaching sale. ID: {stripe_payment_id}"
        )
        return

    num_payments           = 1
    contracted_revenue_aud = amount_aud
    is_primary             = True

    # A payment plan's first instalment arrives as a bare charge with no invoice,
    # so resolve the plan from the customer before falling back to "1 payment".
    if not subscription_id:
        subscription_id = find_plan_subscription_for_charge(
            data_object.get("customer"), amount_paid, currency, stripe_created
        )

    if subscription_id:
        payments, total_rev, is_primary = get_stripe_subscription_details(subscription_id)
        num_payments           = payments
        contracted_revenue_aud = total_rev * exchange_rate

    logger.info(
        f"Stripe Payment: {customer_email}, Amount: {amount_aud:.2f} AUD, "
        f"Payments: {num_payments}, Rev: {contracted_revenue_aud:.2f} AUD, "
        f"primary_strategy={is_primary}"
    )

    row_num = find_row_by_email(customer_email)
    if row_num:
        # Check if column I (Cash Collected) already has a value.
        # If it does, this is a subsequent payment plan instalment — skip the
        # update entirely to avoid overwriting the original sale data.
        all_rows = sheets_read_all()
        existing_row_data = all_rows[row_num - 1] if row_num - 1 < len(all_rows) else []
        cash_col = COL["Cash Collected (AUD)"]  # index 8, column I
        existing_cash = existing_row_data[cash_col].strip() if len(existing_row_data) > cash_col else ""
        if existing_cash:
            logger.info(
                f"Skipping Stripe payment update for {customer_email} at row {row_num} — "
                f"Cash Collected (column I) already has a value ('{existing_cash}'). "
                f"Subsequent instalment payment ignored to preserve original sale data."
            )
            # The GHL "won" handler may have filled I/J/K first; Program still
            # needs the product name, which only this payment event carries.
            record_program(row_num, product_name)
            return
        # A deposit already paid on this row is part of what the client has handed
        # over, so it belongs in Cash Collected. It stays in AI/AJ as the record of
        # what was paid and when.
        deposit_aud = read_deposit_aud(row_num)
        cash_aud    = amount_aud + deposit_aud
        if deposit_aud:
            if num_payments > 1:
                # The plan total already carries the deposit (a "$750 today +
                # $1,000 x 11" plan is sold as a $12,000 program), so only the
                # cash figure moves.
                contracted_revenue_aud = max(contracted_revenue_aud, cash_aud)
            else:
                contracted_revenue_aud = cash_aud
            logger.info(
                f"Adding deposit of {deposit_aud:.2f} AUD already on row {row_num} to this payment: "
                f"Cash Collected {amount_aud:.2f} -> {cash_aud:.2f} AUD"
            )
        # Write bare numbers (no "$", no thousands separator) and an ISO date with
        # USER_ENTERED, so Sheets stores real numeric/date values that the column's
        # own currency/date format then renders. Writing "$1,000.00" as RAW stored
        # text, which is what forced manual retyping of every sale.
        sheets_update_range(
            row_num, "I",
            [f"{cash_aud:.2f}", str(num_payments), f"{contracted_revenue_aud:.2f}"],
            value_input_option="USER_ENTERED",
        )
        sheets_update_cell(row_num, "R", payment_date, value_input_option="USER_ENTERED")
        logger.info(f"Updated Stripe payment for {customer_email} at row {row_num} (purchase date: {payment_date})")
        record_program(row_num, product_name)

        # Validate: flag row red if Date of Purchase is before Appointment Date
        appt_col = COL["Appointment Time"]  # index 1, column B
        appt_date_str = existing_row_data[appt_col].strip() if len(existing_row_data) > appt_col else ""
        if appt_date_str and payment_date:
            try:
                # Try parsing appointment date (YYYY-MM-DD format)
                appt_date = datetime.strptime(appt_date_str[:10], "%Y-%m-%d").date()
                purchase_date = datetime.strptime(payment_date, "%Y-%m-%d").date()
                if purchase_date < appt_date:
                    logger.warning(
                        f"Date of Purchase ({payment_date}) is BEFORE Appointment Date ({appt_date_str}) "
                        f"for {customer_email} at row {row_num} — flagging row red"
                    )
                    sheets_highlight_row(row_num, 1.0, 0.0, 0.0)  # Red highlight
            except (ValueError, TypeError) as e:
                logger.warning(f"Could not parse dates for validation: appt='{appt_date_str}', purchase='{payment_date}': {e}")

        if subscription_id and not is_primary:
            logger.info(f"Fallback strategy used for {customer_email} — highlighting row orange")
            sheets_highlight_row(row_num, 1.0, 200 / 255, 100 / 255)
    else:
        pass  # No matching row — unmatched payment handling to be built later


def handle_subscription_created(event: dict):
    """
    Correct a row that was written as a single payment when it is really the first
    instalment of a payment plan.

    ThriveCart charges the first instalment BEFORE it creates the Stripe
    subscription — observed gap ~6 seconds. charge.succeeded therefore arrives
    while the customer still has no subscription, so no amount of plan-matching on
    the charge can see the plan, and the row is written as 1 payment. The
    subscription's own first invoice is $0 (it is created in trial), so no later
    invoice event carries the plan either. customer.subscription.created is the only
    event that knows the truth, and it arrives after the row is already written.

    This handler is deliberately narrow. It only ever touches Number of Payments (J)
    and Contracted Revenue (K), only when the existing Cash Collected equals one
    cycle of this plan, and only when Payments currently reads 1 or is blank.
    Cash Collected and Date of Purchase are never modified, so a plan instalment can
    never be mistaken for extra cash.
    """
    sub = event["data"]["object"]
    subscription_id = sub.get("id")
    customer_id     = sub.get("customer")

    num_payments, total_amount, _is_primary = get_stripe_subscription_details(subscription_id)
    if num_payments <= 1:
        logger.info(
            f"Subscription {subscription_id}: reads as a single payment, nothing to correct"
        )
        return

    per_cycle_amount = total_amount / num_payments if num_payments else 0.0
    currency         = (sub.get("currency") or "aud").lower()
    exchange_rate    = get_exchange_rate(currency, "AUD")
    per_cycle_aud    = per_cycle_amount * exchange_rate
    total_aud        = total_amount * exchange_rate

    customer_email = None
    try:
        customer = stripe.Customer.retrieve(customer_id)
        customer_email = (customer.get("email") or "").strip().lower()
    except Exception as e:
        logger.error(f"Subscription {subscription_id}: could not retrieve customer {customer_id}: {e}")
        return
    if not customer_email:
        logger.warning(f"Subscription {subscription_id}: customer {customer_id} has no email")
        return

    row_num = find_row_by_email(customer_email)
    if not row_num:
        logger.info(
            f"Subscription {subscription_id}: no Sales Calls row for {customer_email} — nothing to correct"
        )
        return

    all_rows = sheets_read_all()
    row_data = all_rows[row_num - 1] if row_num - 1 < len(all_rows) else []

    def _cell(name: str) -> str:
        idx = COL[name]
        return row_data[idx].strip() if len(row_data) > idx else ""

    existing_cash_raw     = _cell("Cash Collected (AUD)")
    existing_payments_raw = _cell("Number of Payments")

    if not existing_cash_raw:
        logger.info(
            f"Subscription {subscription_id}: row {row_num} ({customer_email}) has no Cash Collected yet — "
            f"leaving it to the payment webhook"
        )
        return

    try:
        existing_cash = float(_strip_currency_text(existing_cash_raw))
    except (ValueError, TypeError):
        logger.warning(
            f"Subscription {subscription_id}: row {row_num} Cash Collected "
            f"('{existing_cash_raw}') is not a number — not touching it"
        )
        return

    existing_payments = None
    if existing_payments_raw:
        try:
            existing_payments = int(float(_strip_currency_text(existing_payments_raw)))
        except (ValueError, TypeError):
            logger.warning(
                f"Subscription {subscription_id}: row {row_num} Number of Payments "
                f"('{existing_payments_raw}') is not a number — not touching it"
            )
            return

    if existing_payments is not None and existing_payments > 1:
        logger.info(
            f"Subscription {subscription_id}: row {row_num} ({customer_email}) already shows "
            f"{existing_payments} payments — already correct, leaving it alone"
        )
        return

    # The row must hold exactly one cycle of THIS plan. Anything else (a deposit, a
    # pay-in-full, a different product) is not ours to rewrite. When a deposit was
    # paid first, Cash Collected is "first instalment + deposit", so the deposit is
    # subtracted before the comparison — the remainder still has to be at most one
    # cycle.
    deposit_aud = read_deposit_aud(row_num)
    cash_ex_deposit = existing_cash - deposit_aud
    matches_cycle = abs(existing_cash - per_cycle_aud) <= 0.01 or (
        deposit_aud > 0 and 0 < cash_ex_deposit <= per_cycle_aud + 0.01
    )
    if not matches_cycle:
        logger.info(
            f"Subscription {subscription_id}: row {row_num} ({customer_email}) shows "
            f"{existing_cash:.2f} AUD but one cycle of this plan is {per_cycle_aud:.2f} AUD — "
            f"not a first instalment, leaving it alone"
        )
        return

    sheets_update_range(
        row_num, "J",
        [str(num_payments), f"{total_aud:.2f}"],
        value_input_option="USER_ENTERED",
    )
    logger.info(
        f"Backfilled payment plan for {customer_email} at row {row_num} from subscription "
        f"{subscription_id}: Number of Payments 1 → {num_payments}, "
        f"Contracted Revenue {existing_cash:.2f} → {total_aud:.2f} AUD "
        f"(Cash Collected left at {existing_cash:.2f})"
    )

# ─── Webhook Endpoints ────────────────────────────────────────

# ---------------------------------------------------------------------------
# ThriveCart webhook — PayPal purchases
# ---------------------------------------------------------------------------
# Stripe purchases already reach the sheet through /stripe-webhook. Purchases a
# buyer pays with PayPal never touch Stripe, so no Stripe event fires and the row
# stays blank (row 1113 Kim Hamilton, A$10,000 Mastermind PIF, 8 Oct 2026). This
# endpoint takes ThriveCart's own order notification and fills the row for any
# order whose processor is NOT Stripe. Stripe orders are ignored here on purpose
# so the two paths can never both write the same sale.
#
# ThriveCart posts application/x-www-form-urlencoded with nested keys
# (customer[email], order[processor], order[charges][0][amount], ...). There is
# no signature header — authenticity is the account's "secret word" echoed in
# `thrivecart_secret`, compared against THRIVECART_SECRET.

THRIVECART_SECRET = os.environ.get("THRIVECART_SECRET", "")
THRIVECART_SALE_EVENTS = {"order.success"}

_PAYMENT_COUNT_PATTERNS = [
    re.compile(r"for\s+(\d{1,2})\s+(?:months?|payments?|instal(?:l)?ments?|weeks?)", re.IGNORECASE),
    re.compile(r"(\d{1,2})\s+(?:monthly\s+)?(?:payments|instal(?:l)?ments)", re.IGNORECASE),
    re.compile(r"(\d{1,2})\s*[x×]\s*\$", re.IGNORECASE),
]
_PIF_PATTERN = re.compile(r"pay(?:ment)?\s*in\s*full|\bPIF\b|one[- ]time", re.IGNORECASE)


def parse_nested_form(raw: bytes) -> dict:
    """Decode PHP-style nested form keys into dicts/lists:
    'order[charges][0][amount]=100' -> {'order': {'charges': [{'amount': '100'}]}}."""
    from urllib.parse import parse_qsl

    root: dict = {}
    for key, value in parse_qsl(raw.decode("utf-8", errors="replace"), keep_blank_values=True):
        parts = re.findall(r"[^\[\]]+", key)
        if not parts:
            continue
        node = root
        for i, part in enumerate(parts):
            last = i == len(parts) - 1
            if last:
                node[part] = value
            else:
                node = node.setdefault(part, {})
                if not isinstance(node, dict):
                    break
    return _dicts_to_lists(root)


def _dicts_to_lists(node):
    if isinstance(node, dict):
        node = {k: _dicts_to_lists(v) for k, v in node.items()}
        if node and all(str(k).isdigit() for k in node):
            return [node[k] for k in sorted(node, key=int)]
    return node


def _tc_money(node: dict, key: str) -> float:
    """ThriveCart amounts are integer cents; a `<key>_str` twin, when present,
    is already in dollars and is preferred."""
    if not isinstance(node, dict):
        return 0.0
    s = node.get(f"{key}_str")
    if s not in (None, ""):
        try:
            return float(str(s).replace(",", ""))
        except ValueError:
            pass
    v = node.get(key)
    try:
        return int(float(v)) / 100.0
    except (TypeError, ValueError):
        return 0.0


def _as_list(v) -> list:
    if isinstance(v, list):
        return v
    if isinstance(v, dict):
        return list(v.values())
    return []


def thrivecart_plan_text(payload: dict) -> str:
    """Every product / pricing-option string on the order, joined for matching."""
    order = payload.get("order") or {}
    parts: list[str] = []
    for charge in _as_list(order.get("charges")) + _as_list(order.get("future_charges")):
        if isinstance(charge, dict):
            for k in ("name", "payment_plan_name", "pricing_option_name", "item_pricing_option_name", "reference"):
                if charge.get(k):
                    parts.append(str(charge[k]))
    for p in _as_list(payload.get("purchases")):
        parts.append(str(p))
    return " | ".join(parts)


def thrivecart_payment_count(payload: dict, plan_text: str) -> tuple[int, bool]:
    """(number_of_payments, confident). Pricing-option wording first
    ("Payment Plan: $965 NZD Per Month For 14 Months", "Pay In Full: $10,000"),
    then the shape of future_charges. Not confident -> caller highlights orange."""
    for pat in _PAYMENT_COUNT_PATTERNS:
        m = pat.search(plan_text or "")
        if m:
            n = int(m.group(1))
            if 1 <= n <= 36:
                return n, True
    if _PIF_PATTERN.search(plan_text or ""):
        return 1, True
    order = payload.get("order") or {}
    future = [c for c in _as_list(order.get("future_charges")) if isinstance(c, dict)]
    recurring = [c for c in _as_list(order.get("charges"))
                 if isinstance(c, dict) and str(c.get("frequency", "single")).lower() not in ("", "single", "one-off")]
    if not future and not recurring:
        return 1, True
    if len(future) > 1:
        return 1 + len(future), False
    return 1, False


def handle_thrivecart_order(payload: dict) -> str:
    """Write a non-Stripe ThriveCart sale (or deposit) to its Sales Calls row.
    Returns a short status string for the response/logs."""
    event = str(payload.get("event", ""))
    order = payload.get("order") or {}
    processor = str(order.get("processor", "")).lower()
    customer = payload.get("customer") or {}
    email = str(customer.get("email", "")).strip()
    phone = str(customer.get("contactno") or customer.get("phone") or "").strip()
    order_id = payload.get("order_id", "")

    if event not in THRIVECART_SALE_EVENTS:
        return f"ignored event {event or '?'}"
    if str(payload.get("mode", "live")).lower() == "test" or str(payload.get("mode_int", "2")) == "1":
        logger.info(f"ThriveCart test-mode order {order_id} ignored")
        return "ignored test mode"
    if processor == "stripe" or not processor:
        # Stripe orders arrive via /stripe-webhook with plan detail from Stripe.
        return f"ignored processor {processor or 'unknown'}"
    if not email:
        logger.warning(f"ThriveCart {processor} order {order_id} has no customer email")
        return "no email"

    currency = str(payload.get("currency") or "AUD").lower()
    amount = _tc_money(order, "total")
    if not amount:
        amount = sum(_tc_money(c, "amount") for c in _as_list(order.get("charges")) if isinstance(c, dict))
    rate = get_exchange_rate(currency, "AUD")
    amount_aud = amount * rate
    payment_date = datetime.now(AEST).strftime("%Y-%m-%d")
    plan_text = thrivecart_plan_text(payload)

    logger.info(
        f"ThriveCart {processor} order {order_id}: {email}, {amount:.2f} {currency.upper()} "
        f"({amount_aud:.2f} AUD), plan='{plan_text}'"
    )

    if is_deposit_payment(plan_text):
        row = find_row_by_email(email, phone=phone)
        if row:
            record_deposit(row, amount_aud, payment_date, email)
            return f"deposit row {row}"
        logger.warning(f"UNMATCHED ThriveCart {processor} deposit {amount_aud:.2f} AUD from {email} (order {order_id})")
        return "deposit unmatched"

    if amount_aud <= FRONT_END_MAX_AUD:
        return "ignored front-end"

    num_payments, confident = thrivecart_payment_count(payload, plan_text)
    contracted_aud = amount_aud * num_payments

    row = find_row_by_email(email, phone=phone)
    if not row:
        logger.warning(
            f"UNMATCHED ThriveCart {processor} sale {amount_aud:.2f} AUD from {email} "
            f"(order {order_id}, '{plan_text}') — no Sales Calls row, add by hand"
        )
        return "sale unmatched"

    existing = sheets_read_cell(row, "I")
    if existing:
        logger.info(f"ThriveCart order {order_id}: row {row} already has Cash Collected '{existing}' — not overwritten")
        record_program(row, plan_text)
        return f"row {row} already filled"

    deposit_aud = read_deposit_aud(row)
    cash_aud = amount_aud + deposit_aud
    if deposit_aud:
        contracted_aud = max(contracted_aud, cash_aud) if num_payments > 1 else cash_aud

    sheets_update_range(
        row, "I",
        [f"{cash_aud:.2f}", str(num_payments), f"{contracted_aud:.2f}"],
        value_input_option="USER_ENTERED",
    )
    sheets_update_cell(row, "R", payment_date, value_input_option="USER_ENTERED")
    record_program(row, plan_text)
    if not confident:
        sheets_highlight_row(row, 1.0, 200 / 255, 100 / 255)  # orange = guessed plan, check it
    logger.info(
        f"ThriveCart {processor} sale written to row {row}: {cash_aud:.2f} / {num_payments} / "
        f"{contracted_aud:.2f} AUD, DOP {payment_date}, confident_plan={confident}"
    )
    return f"sale row {row}"


@app.api_route("/thrivecart-webhook", methods=["GET", "HEAD", "POST"])
async def thrivecart_webhook(request: Request):
    # ThriveCart validates a new webhook URL with HEAD (and POST) and needs a 2xx.
    if request.method in ("GET", "HEAD"):
        return JSONResponse(content={"status": "ok"}, status_code=200)

    raw = await request.body()
    if "json" in (request.headers.get("content-type") or "").lower():
        try:
            payload = json.loads(raw or b"{}")
        except ValueError:
            return JSONResponse(content={"error": "Invalid JSON"}, status_code=400)
    else:
        payload = parse_nested_form(raw)

    if not payload.get("event"):
        # ThriveCart's URL-validation POST carries no order — just acknowledge it.
        return JSONResponse(content={"status": "ok"}, status_code=200)

    if not THRIVECART_SECRET:
        logger.error("THRIVECART_SECRET is not set — ThriveCart webhook rejected")
        return JSONResponse(content={"error": "Webhook secret not configured"}, status_code=500)
    if not hmac.compare_digest(str(payload.get("thrivecart_secret", "")), THRIVECART_SECRET):
        logger.error("ThriveCart webhook with wrong secret word rejected")
        return JSONResponse(content={"error": "Invalid secret"}, status_code=401)

    try:
        status = handle_thrivecart_order(payload)
    except Exception as e:  # never make ThriveCart retry-storm on our bug
        logger.exception(f"ThriveCart webhook failed: {e}")
        status = "error"
    return JSONResponse(content={"status": status}, status_code=200)


@app.post("/stripe-webhook")
async def stripe_webhook(request: Request):
    payload    = await request.body()
    sig_header = request.headers.get("stripe-signature")

    if not STRIPE_WEBHOOK_SECRET:
        logger.error("STRIPE_WEBHOOK_SECRET is not set")
        return JSONResponse(content={"error": "Webhook secret not configured"}, status_code=500)

    try:
        event = stripe.Webhook.construct_event(payload, sig_header, STRIPE_WEBHOOK_SECRET)
    except ValueError:
        logger.error("Invalid Stripe payload")
        return JSONResponse(content={"error": "Invalid payload"}, status_code=400)
    except stripe.error.SignatureVerificationError:
        logger.error("Invalid Stripe signature")
        return JSONResponse(content={"error": "Invalid signature"}, status_code=400)

    if event["type"] in ["payment_intent.succeeded", "invoice.payment_succeeded", "charge.succeeded"]:
        handle_stripe_payment(event)
    elif event["type"] == "customer.subscription.created":
        # Already enabled on the Stripe endpoint but previously ignored. It is the
        # only event that knows a charge was a payment plan's first instalment.
        handle_subscription_created(event)

    return JSONResponse(content={"status": "success"}, status_code=200)


@app.post("/fathom-webhook")
async def fathom_webhook(request: Request):
    """
    Receive a Fathom call-recording webhook, match the attendee email to a
    Sales Calls row and write the share_url to column S. If no match, append
    to the 'Unmatched Fathom' tab. Transcript + summary always logged to the
    'Fathom Logs' tab for later analysis.
    """
    raw_body = await request.body()

    if not _fathom_secrets():
        logger.error("FATHOM_WEBHOOK_SECRETS is not set — cannot verify Fathom webhooks")
        return JSONResponse(content={"error": "Webhook secrets not configured"}, status_code=500)

    headers = {k.lower(): v for k, v in request.headers.items()}
    ok, reason = verify_fathom_signature(headers, raw_body)
    if not ok:
        # Best-effort: peek at the (unverified) payload to log who recorded the meeting.
        # We don't ACT on the payload — just log enough info to identify which Fathom
        # account is sending the un-verifiable events.
        recorded_by_email = ""
        title_for_debug = ""
        webhook_id = headers.get("webhook-id", "")
        try:
            peek = json.loads(raw_body)
            recorded_by_email = ((peek.get("recorded_by") or {}).get("email") or "").strip()
            title_for_debug = (peek.get("title") or "").strip()
        except Exception:
            pass
        logger.error(
            f"Fathom signature verification failed: {reason} | "
            f"recorded_by={recorded_by_email!r} title={title_for_debug!r} webhook_id={webhook_id!r}"
        )
        return JSONResponse(content={"error": "Invalid signature"}, status_code=400)

    try:
        payload = json.loads(raw_body)
    except Exception:
        logger.error("Fathom webhook: invalid JSON body")
        return JSONResponse(content={"error": "Invalid JSON"}, status_code=400)

    title     = (payload.get("title") or "").strip()
    share_url = (payload.get("share_url") or "").strip()
    if not share_url:
        logger.warning("Fathom webhook missing share_url — skipping")
        return JSONResponse(content={"status": "ok", "detail": "no share_url"}, status_code=200)

    name, email = extract_fathom_attendee(payload)
    if not email:
        logger.info(f"Fathom: no external attendee, skipping (title={title!r})")
        return JSONResponse(content={"status": "ok", "detail": "internal-only meeting"}, status_code=200)

    # Always log transcript + summary to the Fathom Logs tab
    transcript_raw = payload.get("transcript", "")
    if isinstance(transcript_raw, list):
        transcript_text = json.dumps(transcript_raw, default=str)
    else:
        transcript_text = str(transcript_raw or "")
    if len(transcript_text) > 45000:
        transcript_text = transcript_text[:45000] + "…[truncated]"

    summary_raw = payload.get("default_summary", "")
    if isinstance(summary_raw, (dict, list)):
        summary_text = json.dumps(summary_raw, default=str)
    else:
        summary_text = str(summary_raw or "")

    timestamp = datetime.now(AEST).strftime("%Y-%m-%d %H:%M:%S")
    sheets_append_row(
        [timestamp, email, share_url, title, summary_text, transcript_text],
        tab="Fathom Logs",
    )

    # Try to match email against Sales Calls
    row_num = find_row_by_email(email, tab="Sales Calls")
    if row_num:
        existing = fathom_sales_call_recording_value(row_num)
        if existing:
            logger.info(
                f"Fathom: Sales Calls S{row_num} already has '{existing}' for {email} — not overwriting"
            )
        else:
            sheets_update_cell(row_num, "S", share_url, tab="Sales Calls")
            logger.info(f"Fathom: wrote {share_url} to Sales Calls S{row_num} for {email}")
    else:
        if fathom_share_url_already_in_unmatched(share_url):
            logger.info(f"Fathom: share_url {share_url} already in Unmatched Fathom — not duplicating")
        else:
            sheets_append_row([name or "", email, share_url], tab="Unmatched Fathom")
            logger.info(f"Fathom: no match for {email}, appended to Unmatched Fathom")

    return JSONResponse(content={"status": "ok"}, status_code=200)


@app.post("/triage-booked")
async def triage_booked(request: Request):
    """Handle a new triage call booking."""
    try:
        body = await request.json()
    except Exception:
        body = {}

    logger.info(f"Triage booked webhook received:\n{json.dumps(body, indent=2, default=str)[:6000]}")

    # --- DEBUG: log every user/assignment-related field to diagnose setter mapping ---
    _user_fields = [
        "assigned_user", "assignedUserId", "assigned_user_id", "assignedUser",
        "calendarOwnerId", "selectedUsers", "userId", "user_id",
        "appoinmentStatus",  # GHL misspelling
        "appointmentStatus",
    ]
    _calendar_obj_debug = body.get("calendar", {}) or {}
    logger.info(
        "[DEBUG triage-setter] Top-level user fields: " +
        ", ".join(f"{k}={repr(body.get(k))}" for k in _user_fields)
    )
    logger.info(
        "[DEBUG triage-setter] calendar obj user fields: " +
        f"calendarOwnerId={repr(_calendar_obj_debug.get('calendarOwnerId'))} "
        f"selectedUsers={repr(_calendar_obj_debug.get('selectedUsers'))} "
        f"userId={repr(_calendar_obj_debug.get('userId'))} "
        f"appoinmentStatus={repr(_calendar_obj_debug.get('appoinmentStatus'))}"
    )
    _contact_obj_debug = body.get("contact", {}) or {}
    logger.info(
        "[DEBUG triage-setter] contact obj: " +
        f"assignedTo={repr(_contact_obj_debug.get('assignedTo'))} "
        f"assignedUser={repr(_contact_obj_debug.get('assignedUser'))} "
        f"userId={repr(_contact_obj_debug.get('userId'))}"
    )
    # --- END DEBUG ---

    first_name = extract_field(body, "first_name", "firstName")
    last_name  = extract_field(body, "last_name",  "lastName")
    email      = extract_field(body, "email")
    phone      = extract_field(body, "phone")
    utm_call   = extract_field(body, "utm_call")
    utm_stage  = extract_field(body, "utm_stage")
    utm_source = extract_field(body, "utm_source")
    tags       = extract_tags(body)

    start_time_str = extract_field(
        body, "appointment_start", "startTime", "start_time", "appointmentStartTime",
    )
    calendar_obj = body.get("calendar", {}) or {}
    if not start_time_str:
        start_time_str = str(calendar_obj.get("startTime", ""))

    # Read setter name: first try customData.assigned_user, then fall back to
    # user.firstName. Both have been confirmed present in the webhook payload.
    assigned_user = (
        str((body.get("customData", {}) or {}).get("assigned_user", "") or "").strip()
        or str((body.get("user", {}) or {}).get("firstName", "") or "").strip()
    )
    logger.info(f"[triage-setter] setter value extracted: {repr(assigned_user)}")
    contact_id = extract_field(body, "contact_id", "contactId", "contact.id")

    if not email and contact_id:
        contact = ghl_get_contact(contact_id)
        if contact:
            first_name  = first_name  or contact.get("firstName", "")
            last_name   = last_name   or contact.get("lastName",  "")
            email       = email       or contact.get("email",     "")
            phone       = phone       or contact.get("phone",     "")
            utm_call    = utm_call    or get_cf_value(contact, CF_UTM_CALL)
            utm_stage   = utm_stage   or get_cf_value(contact, CF_UTM_STAGE)
            utm_source  = utm_source  or get_cf_value(contact, CF_UTM_SOURCE)
            tags        = tags        or [t.lower() for t in contact.get("tags", [])]

    if not email:
        logger.warning("No email found for triage booked — skipping")
        return JSONResponse(content={"status": "ok"}, status_code=200)

    now_aest = datetime.now(AEST)
    date_booked = now_aest.strftime("%Y-%m-%d")

    date_of_call = ""
    if start_time_str:
        try:
            s = str(start_time_str).strip()
            clean = s.replace("Z", "+00:00")
            dt = datetime.fromisoformat(clean)
            if dt.tzinfo is None:
                tz_name = (
                    calendar_obj.get("selectedTimezone")
                    or body.get("selectedTimezone")
                    or "Australia/Brisbane"
                )
                try:
                    import zoneinfo
                    local_tz = zoneinfo.ZoneInfo(tz_name)
                except Exception:
                    import pytz
                    local_tz = pytz.timezone(tz_name)
                dt = dt.replace(tzinfo=local_tz)
            date_of_call = dt.strftime("%Y-%m-%d")
        except Exception:
            try:
                if ", " in s:
                    s = s.split(", ", 1)[1]
                for fmt in ("%d %B %Y %I:%M %p", "%d %B %Y", "%B %d, %Y %I:%M %p", "%B %d, %Y"):
                    try:
                        dt = datetime.strptime(s, fmt)
                        date_of_call = dt.strftime("%Y-%m-%d")
                        break
                    except ValueError:
                        continue
            except Exception:
                pass
        if not date_of_call:
            date_of_call = str(start_time_str)[:10]

    lead_source = determine_lead_source(utm_source, tags)
    
    setter = assigned_user if assigned_user else ""

    call_source = determine_call_source(utm_call)

    row = [
        date_booked,    # 0:  A: Date Added
        date_of_call,   # 1:  B: Appointment Time
        first_name,     # 2:  C: First Name
        last_name,      # 3:  D: Last Name
        email,          # 4:  E: Email
        phone,          # 5:  F: Phone
        "",             # 6:  G: Showed/Status
        "",             # 7:  H: Roadmap Booked
        lead_source,    # 8:  I: Lead Source
        call_source,    # 9:  J: Call Source
        utm_call,       # 10: K: Webinar ID
        utm_stage,      # 11: L: Stage
        setter,         # 12: M: Setter
        "",             # 13: N: Notes
    ]

    existing_row = find_row_by_email(email, tab="Triage Calls")
    if existing_row:
        logger.info(f"Duplicate found at row {existing_row} in Triage Calls for {email} — updating")
        all_rows = sheets_read_all(tab="Triage Calls", range_str="A:N")
        if existing_row - 1 < len(all_rows):
            old = all_rows[existing_row - 1]
            for preserve_col in ["Showed", "Roadmap Booked", "Notes"]:
                idx = TRIAGE_COL[preserve_col]
                if idx < len(old) and old[idx].strip():
                    row[idx] = old[idx]
        sheets_update_row(existing_row, row, tab="Triage Calls")
    else:
        logger.info(f"New triage contact {email} — appending row")
        sheets_append_row(row, tab="Triage Calls")

    return JSONResponse(content={"status": "ok"}, status_code=200)


@app.post("/triage-cancelled")
async def triage_cancelled(request: Request):
    """Handle a triage call cancellation."""
    try:
        body = await request.json()
    except Exception:
        body = {}

    logger.info(f"Triage cancelled webhook received:\n{json.dumps(body, indent=2, default=str)[:1000]}")
    
    email = extract_field(body, "email")
    if not email:
        contact_id = extract_field(body, "contact_id", "contactId", "contact.id")
        if contact_id:
            contact = ghl_get_contact(contact_id)
            email = contact.get("email", "").strip()
            
    if not email:
        logger.warning("No email found for triage cancelled — skipping")
        return JSONResponse(content={"status": "ok"}, status_code=200)

    existing_row = find_row_by_email(email, tab="Triage Calls")
    if existing_row:
        # Guard: don't overwrite an existing No-Show with Cancelled — a no-show
        # is a stronger fact than a subsequent cancellation.
        current_g = sheets_read_cell(existing_row, "G", tab="Triage Calls")
        if current_g == "No-Show":
            logger.info(f"Triage cancelled guard: row {existing_row} for {email} is 'No-Show' — skipping")
        else:
            sheets_update_cell(existing_row, "G", "Cancelled", tab="Triage Calls")
            sheets_update_cell(existing_row, "H", "Cancelled", tab="Triage Calls")
            logger.info(f"Updated Triage Call Showed + Roadmap Booked to Cancelled for {email} at row {existing_row}")
    else:
        logger.warning(f"No Triage Call row found for {email} to cancel")

    return JSONResponse(content={"status": "ok"}, status_code=200)


@app.post("/triage-lost")
async def triage_lost(request: Request):
    """Handle a triage call lost/disqualified event — write 'No' to Showed (column G)."""
    try:
        body = await request.json()
    except Exception:
        body = {}

    logger.info(f"Triage lost webhook received:\n{json.dumps(body, indent=2, default=str)[:1000]}")

    email = extract_field(body, "email")
    if not email:
        contact_id = extract_field(body, "contact_id", "contactId", "contact.id")
        if contact_id:
            contact = ghl_get_contact(contact_id)
            email = contact.get("email", "").strip()

    if not email:
        logger.warning("No email found for triage lost — skipping")
        return JSONResponse(content={"status": "ok"}, status_code=200)

    existing_row = find_row_by_email(email, tab="Triage Calls")
    if existing_row:
        # Guard: don't overwrite an existing No-Show or Cancelled with 'No' —
        # those are stronger facts than a later lost/disqualified event.
        current_g = sheets_read_cell(existing_row, "G", tab="Triage Calls")
        if current_g in ("No-Show", "Cancelled"):
            logger.info(f"Triage lost guard: row {existing_row} for {email} is '{current_g}' — skipping")
        else:
            sheets_update_cell(existing_row, "G", "No", tab="Triage Calls")
            logger.info(f"Updated Triage Call Showed to 'No' for {email} at row {existing_row}")
    else:
        logger.warning(f"No Triage Call row found for {email} — cannot mark lost")

    return JSONResponse(content={"status": "ok"}, status_code=200)


@app.post("/triage-status")
async def triage_status(request: Request):
    """Handle a triage call status update (Showed/No-Show)."""
    try:
        body = await request.json()
    except Exception:
        body = {}

    logger.info(f"Triage status webhook received:\n{json.dumps(body, indent=2, default=str)[:1000]}")
    
    status = extract_field(body, "status", "appointmentStatus", "appointment_status").lower()
    appt = body.get("appointment", {}) or {}
    cal  = body.get("calendar", {}) or {}
    if not status:
        status = (
            appt.get("appointmentStatus") or
            appt.get("status") or
            cal.get("appoinmentStatus") or
            cal.get("status") or
            ""
        ).lower()

    showed_value = STATUS_MAP.get(status)
    if not showed_value:
        logger.info(f"Status '{status}' not in STATUS_MAP — ignoring")
        return JSONResponse(content={"status": "ok"}, status_code=200)

    email = extract_field(body, "email")
    if not email:
        contact_id = extract_field(body, "contact_id", "contactId", "contact.id")
        if contact_id:
            contact = ghl_get_contact(contact_id)
            email = contact.get("email", "").strip()
            
    if not email:
        logger.warning("No email found for triage status — skipping")
        return JSONResponse(content={"status": "ok"}, status_code=200)

    existing_row = find_row_by_email(email, tab="Triage Calls")
    if existing_row:
        # Always update Showed (column G)
        sheets_update_cell(existing_row, "G", showed_value, tab="Triage Calls")
        logger.info(f"Updated Triage Call Showed to '{showed_value}' for {email} at row {existing_row}")
        # Also update Roadmap Booked (column H) based on status
        if showed_value == "Showed":
            sheets_update_cell(existing_row, "H", "Maybe", tab="Triage Calls")
            logger.info(f"Set Triage Call Roadmap Booked to 'Maybe' for {email} at row {existing_row}")
        elif showed_value == "No-Show":
            sheets_update_cell(existing_row, "H", "No-Show", tab="Triage Calls")
            logger.info(f"Set Triage Call Roadmap Booked to 'No-Show' for {email} at row {existing_row}")
    else:
        logger.warning(f"No Triage Call row found for {email} to update status")

    return JSONResponse(content={"status": "ok"}, status_code=200)


@app.post("/triage-pipeline")
async def triage_pipeline(request: Request):
    """Handle triage pipeline stage changes — update Showed (G) and Roadmap Booked (H) in Triage Calls."""
    try:
        body = await request.json()
    except Exception:
        body = {}

    logger.info(f"Triage pipeline webhook received:\n{json.dumps(body, indent=2, default=str)[:1000]}")

    stage_name = extract_field(
        body, "pipleline_stage", "pipeline_stage", "stage_name", "opportunity_stage", "stageName"
    ).lower()

    email = extract_field(body, "email")
    if not email:
        contact_id = extract_field(body, "contact_id", "contactId", "contact.id")
        if contact_id:
            contact = ghl_get_contact(contact_id)
            email = contact.get("email", "").strip()

    if not email:
        logger.warning("No email found for triage pipeline event — skipping")
        return JSONResponse(content={"status": "ok"}, status_code=200)

    existing_row = find_row_by_email(email, tab="Triage Calls")
    if not existing_row:
        logger.warning(f"No Triage Calls row found for {email} — cannot update pipeline stage")
        return JSONResponse(content={"status": "ok"}, status_code=200)

    # Read the current G value once — used by the guard for Decision Pending /
    # Won / Wrong Fit / Lost so we never destroy an existing No-Show or
    # Cancelled record. Same safeguard as handle_pipeline_decision_pending on
    # Sales Calls.
    current_g = sheets_read_cell(existing_row, "G", tab="Triage Calls")
    PROTECTED = ("No-Show", "Cancelled")

    if "no-show" in stage_name or "no show" in stage_name or "noshow" in stage_name:
        sheets_update_cell(existing_row, "G", "No-Show", tab="Triage Calls")
        sheets_update_cell(existing_row, "H", "No-Show", tab="Triage Calls")
        logger.info(f"Triage pipeline No-Show: G='No-Show', H='No-Show' for {email} at row {existing_row}")
    elif "decision pending" in stage_name:
        if current_g in PROTECTED:
            logger.info(f"Triage pipeline Decision Pending guard: row {existing_row} for {email} is '{current_g}' — skipping")
        else:
            sheets_update_cell(existing_row, "G", "Showed", tab="Triage Calls")
            sheets_update_cell(existing_row, "H", "Maybe", tab="Triage Calls")
            logger.info(f"Triage pipeline Decision Pending: G='Showed', H='Maybe' for {email} at row {existing_row}")
    elif "won" in stage_name or "roadmap" in stage_name:
        if current_g in PROTECTED:
            logger.info(f"Triage pipeline Won/Roadmap guard: row {existing_row} for {email} is '{current_g}' — skipping")
        else:
            sheets_update_cell(existing_row, "G", "Showed", tab="Triage Calls")
            sheets_update_cell(existing_row, "H", "Yes", tab="Triage Calls")
            logger.info(f"Triage pipeline Won/Roadmap: G='Showed', H='Yes' for {email} at row {existing_row}")
    elif "wrong fit" in stage_name:
        if current_g in PROTECTED:
            logger.info(f"Triage pipeline Wrong Fit guard: row {existing_row} for {email} is '{current_g}' — skipping")
        else:
            sheets_update_cell(existing_row, "G", "Showed", tab="Triage Calls")
            sheets_update_cell(existing_row, "H", "No", tab="Triage Calls")
            logger.info(f"Triage pipeline Wrong Fit: G='Showed', H='No' for {email} at row {existing_row}")
    elif "lost" in stage_name:
        if current_g in PROTECTED:
            logger.info(f"Triage pipeline Lost guard: row {existing_row} for {email} is '{current_g}' — skipping")
        else:
            sheets_update_cell(existing_row, "G", "Showed", tab="Triage Calls")
            sheets_update_cell(existing_row, "H", "No", tab="Triage Calls")
            logger.info(f"Triage pipeline Lost: G='Showed', H='No' for {email} at row {existing_row}")
    elif "cancelled" in stage_name or "canceled" in stage_name:
        # Cancelled can overwrite blank/Showed but must not destroy an existing
        # No-Show — a no-show is a stronger fact than a later cancellation.
        if current_g == "No-Show":
            logger.info(f"Triage pipeline Cancelled guard: row {existing_row} for {email} is 'No-Show' — skipping")
        else:
            sheets_update_cell(existing_row, "G", "Cancelled", tab="Triage Calls")
            sheets_update_cell(existing_row, "H", "Cancelled", tab="Triage Calls")
            logger.info(f"Triage pipeline Cancelled: G='Cancelled', H='Cancelled' for {email} at row {existing_row}")
    else:
        logger.info(f"Triage pipeline: unrecognised stage '{stage_name}' for {email} — no update made")

    return JSONResponse(content={"status": "ok"}, status_code=200)


@app.post("/webhook")
async def webhook(request: Request):
    try:
        body = await request.json()
    except Exception:
        body = {}

    logger.info(f"Webhook received:\n{json.dumps(body, indent=2, default=str)[:6000]}")

    event_type = extract_field(body, "type", "event", "event_type").lower()

    if event_type in ("appointment_created", "appointment.created", "created", "booked"):
        handle_appointment_created(body)

    elif event_type in (
        "appointment_status", "appointment.status", "status_update",
        "status", "showed", "no_show", "noshow", "cancelled",
    ):
        handle_appointment_status(body)

    elif event_type in ("pipeline_lost", "opportunity_lost", "lost"):
        handle_pipeline_lost(body)

    elif event_type in ("opportunity_stage_update", "opportunity.stage_update", "pipeline_stage_update"):
        stage_name = extract_field(
            body, "pipleline_stage", "pipeline_stage", "stage_name", "opportunity_stage", "stageName"
        ).lower()
        if "won" in stage_name or "closed" in stage_name:
            handle_opportunity_won(body)
        elif "lost" in stage_name:
            handle_pipeline_lost(body)
        elif "no-show" in stage_name or "no show" in stage_name or "noshow" in stage_name:
            handle_pipeline_no_show(body)
        elif "decision pending" in stage_name or "long term follow up" in stage_name or "follow up" in stage_name or "deposit paid" in stage_name:
            handle_pipeline_decision_pending(body)
        elif "cancelled" in stage_name or "canceled" in stage_name:
            handle_pipeline_cancelled(body)
        else:
            logger.info(f"Ignoring opportunity stage update: {stage_name}")

    else:
        # Infer from payload content when no explicit type field

        # --- Pipeline / opportunity detection (runs BEFORE appointment fallback) ---
        stage_name = extract_field(
            body,
            "pipleline_stage",   # GHL typo — primary field in live payloads
            "pipeline_stage",
            "stage_name",
            "opportunity_stage",
            "stageName",
        ).lower()

        is_pipeline_event = bool(
            stage_name
            or body.get("pipeline_name")
            or body.get("pipelineName")
            or body.get("opportunity_name")
            or body.get("opportunityName")
        )

        if is_pipeline_event:
            if "won" in stage_name or "closed" in stage_name:
                logger.info(f"Implicit pipeline Won/Closed detected: stage='{stage_name}'")
                handle_opportunity_won(body)
            elif "lost" in stage_name:
                logger.info(f"Implicit pipeline Lost detected: stage='{stage_name}'")
                handle_pipeline_lost(body)
            elif "no-show" in stage_name or "no show" in stage_name or "noshow" in stage_name:
                logger.info(f"Implicit pipeline No-Show detected: stage='{stage_name}'")
                handle_pipeline_no_show(body)
            elif "decision pending" in stage_name or "long term follow up" in stage_name or "follow up" in stage_name or "deposit paid" in stage_name:
                logger.info(f"Implicit pipeline Decision Pending/Follow Up/Deposit Paid detected: stage='{stage_name}'")
                handle_pipeline_decision_pending(body)
            elif "cancelled" in stage_name or "canceled" in stage_name:
                logger.info(f"Implicit pipeline Cancelled detected: stage='{stage_name}'")
                handle_pipeline_cancelled(body)
            else:
                logger.info(f"Ignoring pipeline event with stage='{stage_name}' (not Won/Closed/Lost/No-Show/Decision Pending/Deposit Paid/Cancelled)")
            return JSONResponse(content={"status": "ok"}, status_code=200)

        # --- Appointment status / created fallback ---
        status_val = extract_field(
            body, "status", "appointmentStatus", "appointment_status",
        ).lower()
        cal_status = (body.get("calendar", {}) or {}).get("appoinmentStatus", "").lower()
        effective_status = status_val or cal_status

        if effective_status and effective_status in STATUS_MAP:
            handle_appointment_status(body)
        elif extract_field(body, "contact_id", "contactId") or extract_field(body, "email"):
            handle_appointment_created(body)
        else:
            logger.info("Could not determine event type from payload — logged above")

    return JSONResponse(content={"status": "ok"}, status_code=200)


# ─── Zoom Token Cache ────────────────────────────────────────
#
# The Zoom Server-to-Server OAuth token lasts 1 hour.  We cache it
# in memory with a safety margin of 5 minutes so we never present
# an expired token to the Zoom API.
# ─────────────────────────────────────────────────────────────

_zoom_token_lock = threading.Lock()
_zoom_token_cache = {
    "access_token": None,
    "expires_at": 0.0,          # epoch seconds
}


def get_zoom_access_token() -> str:
    """
    Return a valid Zoom access token, fetching a new one only when
    the cached token is missing or about to expire (< 5 min left).
    Raises RuntimeError on failure.
    """
    with _zoom_token_lock:
        if (
            _zoom_token_cache["access_token"]
            and time.time() < _zoom_token_cache["expires_at"] - 300
        ):
            return _zoom_token_cache["access_token"]

    # Fetch a new token
    logger.info("Requesting new Zoom Server-to-Server OAuth token")
    try:
        resp = http_requests.post(
            "https://zoom.us/oauth/token",
            params={
                "grant_type": "account_credentials",
                "account_id": ZOOM_ACCOUNT_ID,
            },
            auth=(ZOOM_CLIENT_ID, ZOOM_CLIENT_SECRET),
            timeout=15,
        )
        resp.raise_for_status()
        data = resp.json()
    except Exception as exc:
        logger.error(f"Zoom OAuth token request failed: {exc}")
        raise RuntimeError(f"Zoom OAuth token request failed: {exc}") from exc

    token = data.get("access_token")
    expires_in = data.get("expires_in", 3600)
    if not token:
        logger.error(f"Zoom OAuth response missing access_token: {data}")
        raise RuntimeError("Zoom OAuth response missing access_token")

    with _zoom_token_lock:
        _zoom_token_cache["access_token"] = token
        _zoom_token_cache["expires_at"] = time.time() + expires_in

    logger.info(f"Zoom token cached, expires in {expires_in}s")
    return token


def register_zoom_webinar(first_name: str, last_name: str, email: str, webinar_id: str = "") -> dict:
    """
    Register a person for the Zoom webinar specified by webinar_id (or ZOOM_WEBINAR_ID fallback).
    Returns the full Zoom API response dict (contains join_url, etc.).
    Raises RuntimeError on failure.
    """
    wid = webinar_id or ZOOM_WEBINAR_ID
    token = get_zoom_access_token()
    url = f"https://api.zoom.us/v2/webinars/{wid}/registrants"
    payload = {
        "first_name": first_name,
        "last_name": last_name,
        "email": email,
    }
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }
    logger.info(f"Registering {email} for Zoom webinar {wid}")
    try:
        resp = http_requests.post(url, json=payload, headers=headers, timeout=15)
        resp.raise_for_status()
        return resp.json()
    except http_requests.exceptions.HTTPError as exc:
        body = exc.response.text if exc.response is not None else "(no body)"
        logger.error(f"Zoom registrant API error {exc.response.status_code}: {body}")
        raise RuntimeError(f"Zoom API error {exc.response.status_code}: {body}") from exc
    except Exception as exc:
        logger.error(f"Zoom registrant request failed: {exc}")
        raise RuntimeError(f"Zoom registrant request failed: {exc}") from exc


def update_ghl_contact_zoom_link(contact_id: str, join_url: str) -> None:
    """
    Write the Zoom webinar join_url into the GHL contact's custom field
    'contact.zoom_webinar_join_link'.
    Raises RuntimeError on failure.
    """
    url = f"{GHL_BASE_URL}/contacts/{contact_id}"
    headers = {
        "Authorization": f"Bearer {GHL_TOKEN}",
        "Version": "2021-07-28",
        "Content-Type": "application/json",
    }
    body = {
        "customFields": [
            {
                "id": GHL_CF_ZOOM_JOIN_LINK,
                "field_value": join_url,
            }
        ]
    }
    logger.info(f"Updating GHL contact {contact_id} with join_url")
    try:
        resp = http_requests.put(url, json=body, headers=headers, timeout=15)
        resp.raise_for_status()
        logger.info(f"GHL contact {contact_id} updated successfully")
    except http_requests.exceptions.HTTPError as exc:
        resp_body = exc.response.text if exc.response is not None else "(no body)"
        logger.error(f"GHL update error {exc.response.status_code}: {resp_body}")
        raise RuntimeError(f"GHL API error {exc.response.status_code}: {resp_body}") from exc
    except Exception as exc:
        logger.error(f"GHL update request failed: {exc}")
        raise RuntimeError(f"GHL update request failed: {exc}") from exc


# ─── Zoom Webinar Registration Endpoint ──────────────────────
#
# POST /zoom-register
#
# Receives a GHL form-submission webhook, extracts the contact's
# first_name, last_name, email, and contact_id from the payload,
# registers them as a Zoom webinar attendee via Server-to-Server
# OAuth, and writes the unique join_url back to the GHL contact's
# custom field "zoom_webinar_join_link".
#
# Flow:
#   1. Parse & log the incoming GHL payload
#   2. Obtain a cached Zoom S2S OAuth token
#   3. POST to Zoom /webinars/{id}/registrants
#   4. PUT the join_url back to the GHL contact
#   5. Return success / error JSON
# ─────────────────────────────────────────────────────────────

@app.post("/zoom-register")
async def zoom_register(request: Request):
    # --- 1. Receive and log the full payload ---
    try:
        body = await request.json()
    except Exception:
        body = {}
    logger.debug(f"[zoom-register] Full incoming payload: {json.dumps(body, default=str)}")
    logger.info("[zoom-register] Received webhook request")

    # --- Extract required fields (try many common GHL key variants) ---
    first_name = extract_field(
        body,
        "first_name", "firstName", "first_Name", "fname",
        "contact_first_name", "contact.first_name",
        "full_name",  # fallback: will split below
    )
    last_name = extract_field(
        body,
        "last_name", "lastName", "last_Name", "lname",
        "contact_last_name", "contact.last_name",
    )
    email = extract_field(
        body,
        "email", "Email", "contact_email", "contact.email",
    )
    contact_id = extract_field(
        body,
        "contact_id", "contactId", "contact.id", "id",
    )

    # If we only got a full_name and no last_name, try to split it
    if first_name and not last_name and " " in first_name:
        parts = first_name.split(" ", 1)
        first_name = parts[0]
        last_name = parts[1]

    # Fallback: if still missing, try the nested 'contact' object directly
    contact_obj = body.get("contact", {}) or {}
    if not first_name:
        first_name = contact_obj.get("firstName", "") or contact_obj.get("first_name", "")
    if not last_name:
        last_name = contact_obj.get("lastName", "") or contact_obj.get("last_name", "")
    if not email:
        email = contact_obj.get("email", "")
    if not contact_id:
        contact_id = contact_obj.get("id", "")

    # Validate required fields
    missing = []
    if not first_name:
        missing.append("first_name")
    if not email:
        missing.append("email")
    if not contact_id:
        missing.append("contact_id")
    if missing:
        msg = f"Missing required fields: {', '.join(missing)}"
        logger.warning(f"[zoom-register] {msg}")
        return JSONResponse(content={"status": "error", "detail": msg}, status_code=400)

    # Leave last_name empty if not provided — Zoom does not require it

    logger.info(
        f"[zoom-register] Registering: {first_name} {last_name} <{email}> "
        f"(contact_id={contact_id})"
    )

    # --- 2 & 3. Zoom OAuth + register as webinar attendee ---
    if not ZOOM_WEBINAR_ID:
        msg = "ZOOM_WEBINAR_ID environment variable is not set"
        logger.error(f"[zoom-register] {msg}")
        return JSONResponse(content={"status": "error", "detail": msg}, status_code=500)

    try:
        zoom_resp = register_zoom_webinar(first_name, last_name, email)
    except RuntimeError as exc:
        return JSONResponse(
            content={"status": "error", "detail": str(exc)},
            status_code=502,
        )

    join_url = zoom_resp.get("join_url", "")
    if not join_url:
        msg = f"Zoom API did not return a join_url. Response: {zoom_resp}"
        logger.error(f"[zoom-register] {msg}")
        return JSONResponse(content={"status": "error", "detail": msg}, status_code=502)

    logger.info(f"[zoom-register] Got join_url for {email}: {join_url}")

    # --- 4. Write join_url back to GHL contact ---
    try:
        update_ghl_contact_zoom_link(contact_id, join_url)
    except RuntimeError as exc:
        # The Zoom registration succeeded but GHL update failed.
        # Return partial success so the caller knows the join_url.
        return JSONResponse(
            content={
                "status": "partial",
                "detail": f"Zoom registration succeeded but GHL update failed: {exc}",
                "join_url": join_url,
            },
            status_code=207,
        )

    # --- 5. Success ---
    logger.info(f"[zoom-register] Completed successfully for {email}")
    return JSONResponse(
        content={
            "status": "ok",
            "email": email,
            "join_url": join_url,
        },
        status_code=200,
    )


async def _zoom_register_with(request: Request, webinar_id: str, env_name: str, tag: str):
    """Shared body for the per-webinar Zoom registration endpoints."""
    try:
        body = await request.json()
    except Exception:
        body = {}
    logger.info(f"[{tag}] Received webhook request")

    first_name = extract_field(
        body,
        "first_name", "firstName", "first_Name", "fname",
        "contact_first_name", "contact.first_name",
        "full_name",
    )
    last_name = extract_field(
        body,
        "last_name", "lastName", "last_Name", "lname",
        "contact_last_name", "contact.last_name",
    )
    email = extract_field(
        body,
        "email", "Email", "contact_email", "contact.email",
    )
    contact_id = extract_field(
        body,
        "contact_id", "contactId", "contact.id", "id",
    )

    if first_name and not last_name and " " in first_name:
        parts = first_name.split(" ", 1)
        first_name = parts[0]
        last_name = parts[1]

    contact_obj = body.get("contact", {}) or {}
    if not first_name:
        first_name = contact_obj.get("firstName", "") or contact_obj.get("first_name", "")
    if not last_name:
        last_name = contact_obj.get("lastName", "") or contact_obj.get("last_name", "")
    if not email:
        email = contact_obj.get("email", "")
    if not contact_id:
        contact_id = contact_obj.get("id", "")

    missing = []
    if not first_name:
        missing.append("first_name")
    if not email:
        missing.append("email")
    if not contact_id:
        missing.append("contact_id")
    if missing:
        msg = f"Missing required fields: {', '.join(missing)}"
        logger.warning(f"[{tag}] {msg}")
        return JSONResponse(content={"status": "error", "detail": msg}, status_code=400)

    logger.info(
        f"[{tag}] Registering: {first_name} {last_name} <{email}> "
        f"(contact_id={contact_id})"
    )

    if not webinar_id:
        msg = f"{env_name} environment variable is not set"
        logger.error(f"[{tag}] {msg}")
        return JSONResponse(content={"status": "error", "detail": msg}, status_code=500)

    try:
        zoom_resp = register_zoom_webinar(first_name, last_name, email, webinar_id=webinar_id)
    except RuntimeError as exc:
        return JSONResponse(
            content={"status": "error", "detail": str(exc)},
            status_code=502,
        )

    join_url = zoom_resp.get("join_url", "")
    if not join_url:
        msg = f"Zoom API did not return a join_url. Response: {zoom_resp}"
        logger.error(f"[{tag}] {msg}")
        return JSONResponse(content={"status": "error", "detail": msg}, status_code=502)

    logger.info(f"[{tag}] Got join_url for {email}: {join_url}")

    try:
        update_ghl_contact_zoom_link(contact_id, join_url)
    except RuntimeError as exc:
        return JSONResponse(
            content={
                "status": "partial",
                "detail": f"Zoom registration succeeded but GHL update failed: {exc}",
                "join_url": join_url,
            },
            status_code=207,
        )

    logger.info(f"[{tag}] Completed successfully for {email}")
    return JSONResponse(
        content={
            "status": "ok",
            "email": email,
            "join_url": join_url,
        },
        status_code=200,
    )

@app.post("/zoom-register-usa")
async def zoom_register_usa(request: Request):
    """Same as /zoom-register but uses ZOOM_WEBINAR_ID_USA for the USA webinar."""
    return await _zoom_register_with(request, ZOOM_WEBINAR_ID_USA, "ZOOM_WEBINAR_ID_USA", "zoom-register-usa")


@app.post("/zoom-register-uk")
async def zoom_register_uk(request: Request):
    """Same as /zoom-register but uses ZOOM_WEBINAR_ID_UK (a third, separately-set webinar)."""
    return await _zoom_register_with(request, ZOOM_WEBINAR_ID_UK, "ZOOM_WEBINAR_ID_UK", "zoom-register-uk")

# ─── Admin / Backfill Endpoints ───────────────────────────────

# Map phone country-code prefix → country name. Order matters because some
# codes are sub-prefixes of others — we try longer prefixes first in
# _country_from_phone, so this dict can be in any order.
PHONE_CODE_TO_COUNTRY = {
    "1":   "United States",   # also Canada — defaulting to US since that's the relevant new market
    "27":  "South Africa",
    "31":  "Netherlands",
    "32":  "Belgium",
    "33":  "France",
    "34":  "Spain",
    "39":  "Italy",
    "41":  "Switzerland",
    "43":  "Austria",
    "44":  "United Kingdom",
    "45":  "Denmark",
    "46":  "Sweden",
    "47":  "Norway",
    "48":  "Poland",
    "49":  "Germany",
    "52":  "Mexico",
    "54":  "Argentina",
    "55":  "Brazil",
    "56":  "Chile",
    "57":  "Colombia",
    "60":  "Malaysia",
    "61":  "Australia",
    "62":  "Indonesia",
    "63":  "Philippines",
    "64":  "New Zealand",
    "65":  "Singapore",
    "66":  "Thailand",
    "81":  "Japan",
    "86":  "China",
    "91":  "India",
    "351": "Portugal",
    "353": "Ireland",
    "358": "Finland",
    "679": "Fiji",
    "852": "Hong Kong",
    "971": "United Arab Emirates",
}


def _country_from_phone(phone: str) -> str:
    """Determine country from a phone number's international dialling prefix.
    Handles +, spaces, dashes, brackets. Returns '' if no prefix matches."""
    if not phone:
        return ""
    digits = "".join(c for c in str(phone) if c.isdigit())
    if not digits:
        return ""
    # Try longest prefixes first (3-digit), then 2-digit, then 1-digit
    for length in (3, 2, 1):
        prefix = digits[:length]
        if prefix in PHONE_CODE_TO_COUNTRY:
            return PHONE_CODE_TO_COUNTRY[prefix]
    return ""


def _extract_custom_field(contact: dict, field_id) -> str:
    """Get the value of a custom field from a GHL contact by internal field id.
    GHL's contact API only returns custom fields with their internal id (not
    the merge key), so id-based matching is the reliable path. `field_id` may
    be a str or a tuple/list of ids tried in order; first non-empty wins."""
    if not contact or not isinstance(contact, dict) or not field_id:
        return ""
    ids = (field_id,) if isinstance(field_id, str) else tuple(field_id)
    values = {}
    for cf in contact.get("customFields", []) or []:
        if isinstance(cf, dict) and cf.get("id") in ids:
            values[cf.get("id")] = str(cf.get("value") or "").strip()
    for fid in ids:
        if values.get(fid):
            return values[fid]
    return ""


def _extract_monthly_revenue(contact: dict) -> str:
    """Backward-compatible convenience wrapper for the SOB field."""
    return _extract_custom_field(contact, CF_MONTHLY_REVENUE)


def list_ghl_custom_fields() -> list:
    """Fetch every custom field defined for the location. Returns a list of
    dicts with id, name, fieldKey, dataType, model. Used to look up the
    internal id when adding a new field to CUSTOM_FIELD_CONFIG."""
    if not GHL_TOKEN:
        return []
    try:
        r = http_requests.get(
            f"{GHL_BASE_URL}/locations/{GHL_LOCATION_ID}/customFields",
            headers={
                "Authorization": f"Bearer {GHL_TOKEN}",
                "Version": "2021-07-28",
                "Accept": "application/json",
            },
            timeout=15,
        )
        if r.status_code == 200:
            data = r.json() or {}
            return data.get("customFields") or []
        logger.warning(f"GHL customFields list returned {r.status_code}: {r.text[:200]}")
    except Exception as e:
        logger.warning(f"GHL customFields list failed: {e}")
    return []


def _extract_attribution_fields(attribution: dict) -> tuple[str, str]:
    """Extract (campaign, ad/content) from a GHL attribution-source object,
    trying multiple field-name conventions. Returns values normalized to
    UPPERCASE so the same campaign/ad with different casing is treated as one."""
    if not attribution or not isinstance(attribution, dict):
        return "", ""
    campaign = (
        attribution.get("utmCampaign")
        or attribution.get("utm_campaign")
        or attribution.get("campaign")
        or ""
    )
    content = (
        attribution.get("utmContent")
        or attribution.get("utm_content")
        or attribution.get("content")
        or ""
    )
    return str(campaign or "").strip().upper(), str(content or "").strip().upper()


@app.post("/admin/backfill-attribution")
async def backfill_attribution(request: Request):
    """
    Backfill First/Last Touch Campaign/Ad columns by looking up each row's email
    in GHL and pulling its first + last attribution.

    Query params:
      tab        — "Sales Calls" (default) or "Triage Calls"
      start_row  — int, 1-based, default 2
      end_row    — int, 1-based, default = last row of sheet
      last_n     — int, shortcut: process only the last N data rows (overrides start/end)
      dry_run    — "true" (default) or "false". When true, no writes happen.
      verbose    — "true" or "false" (default). When true, include raw GHL attribution
                   objects in the response for debugging.
    """
    params = dict(request.query_params)
    tab        = params.get("tab", "Sales Calls")
    dry_run    = params.get("dry_run", "true").lower() != "false"
    verbose    = params.get("verbose", "false").lower() == "true"

    if not GHL_TOKEN:
        return JSONResponse({"error": "GHL_TOKEN not configured"}, status_code=500)

    if tab == "Sales Calls":
        target_start_col = "U"
        email_col_idx    = COL["Email"]
        range_str        = "A:X"
    elif tab == "Triage Calls":
        target_start_col = "O"
        email_col_idx    = TRIAGE_COL["Email"]
        range_str        = "A:R"
    else:
        return JSONResponse({"error": f"Unknown tab: {tab!r}"}, status_code=400)

    all_rows = sheets_read_all(tab=tab, range_str=range_str)
    if not all_rows:
        return JSONResponse({"error": f"Could not read tab {tab!r}"}, status_code=500)

    total_rows = len(all_rows)  # includes header

    if "last_n" in params:
        try:
            n = int(params["last_n"])
        except ValueError:
            return JSONResponse({"error": "last_n must be an integer"}, status_code=400)
        start_row = max(2, total_rows - n + 1)
        end_row   = total_rows
    else:
        try:
            start_row = int(params.get("start_row", "2"))
            end_row   = int(params.get("end_row", str(total_rows)))
        except ValueError:
            return JSONResponse({"error": "start_row / end_row must be integers"}, status_code=400)
        start_row = max(2, start_row)
        end_row   = min(end_row, total_rows)

    summary = {
        "tab": tab,
        "start_row": start_row,
        "end_row": end_row,
        "dry_run": dry_run,
        "total_rows_in_sheet": total_rows,
        "rows_processed": 0,
        "rows_filled": 0,
        "rows_no_email": 0,
        "rows_no_ghl_match": 0,
        "rows_no_attribution_data": 0,
        "write_success": None,
        "write_error": "",
        "details": [],
    }

    # 0-based column index of target_start_col, for reading current sheet values
    target_start_idx = ord(target_start_col) - ord("A")
    end_col_letter = chr(ord(target_start_col) + 3)  # 4 columns: U..X or O..R
    pending_writes = []

    for row_num in range(start_row, end_row + 1):
        row_idx = row_num - 1
        row = all_rows[row_idx] if row_idx < len(all_rows) else []

        email = ""
        if len(row) > email_col_idx:
            email = str(row[email_col_idx] or "").strip()

        # Capture what's currently in the target cells (for diagnostics)
        current_in_sheet = []
        for off in range(4):
            idx = target_start_idx + off
            current_in_sheet.append(str(row[idx]).strip() if len(row) > idx else "")

        summary["rows_processed"] += 1

        if not email:
            summary["rows_no_email"] += 1
            summary["details"].append({"row": row_num, "status": "no_email", "current_in_sheet": current_in_sheet})
            continue

        contact = ghl_find_contact_by_email(email)
        if not contact:
            summary["rows_no_ghl_match"] += 1
            summary["details"].append({"row": row_num, "email": email, "status": "no_ghl_match", "current_in_sheet": current_in_sheet})
            continue

        first_attr = contact.get("attributionSource", {}) or {}
        last_attr  = contact.get("lastAttributionSource", {}) or {}

        ft_campaign, ft_ad = _extract_attribution_fields(first_attr)
        lt_campaign, lt_ad = _extract_attribution_fields(last_attr)

        if not any([ft_campaign, ft_ad, lt_campaign, lt_ad]):
            entry = {"row": row_num, "email": email, "status": "no_attribution_data", "current_in_sheet": current_in_sheet}
            if verbose:
                entry["first_attribution_raw"] = first_attr
                entry["last_attribution_raw"]  = last_attr
            summary["rows_no_attribution_data"] += 1
            summary["details"].append(entry)
            continue

        if not dry_run:
            pending_writes.append({
                "range": f"{target_start_col}{row_num}:{end_col_letter}{row_num}",
                "values": [[ft_campaign, ft_ad, lt_campaign, lt_ad]],
            })

        entry = {
            "row": row_num,
            "email": email,
            "status": "ok",
            "ft_campaign": ft_campaign,
            "ft_ad": ft_ad,
            "lt_campaign": lt_campaign,
            "lt_ad": lt_ad,
        }
        entry["current_in_sheet"] = current_in_sheet
        if verbose:
            entry["first_attribution_raw"] = first_attr
            entry["last_attribution_raw"]  = last_attr
        summary["rows_filled"] += 1
        summary["details"].append(entry)

    # Single batched write for the whole chunk — avoids hitting Google's per-minute write limit
    if not dry_run and pending_writes:
        ok, err = sheets_batch_update_ranges(pending_writes, tab=tab)
        summary["write_success"] = ok
        summary["write_error"] = err

    return JSONResponse(summary)


@app.post("/admin/backfill-country")
async def backfill_country(request: Request):
    """
    Backfill column Y (Country) on Sales Calls by deriving the country from
    the phone number's international prefix (column F). No GHL lookup needed.

    Query params:
      start_row, end_row, last_n, dry_run — same as /admin/backfill-attribution.
    """
    params = dict(request.query_params)
    tab     = params.get("tab", "Sales Calls")
    dry_run = params.get("dry_run", "true").lower() != "false"

    if tab != "Sales Calls":
        return JSONResponse({"error": f"Country backfill not wired up for tab {tab!r}"}, status_code=400)

    target_col    = "Y"
    email_col_idx = COL["Email"]
    phone_col_idx = COL["Phone"]
    range_str     = "A:Y"

    all_rows = sheets_read_all(tab=tab, range_str=range_str)
    if not all_rows:
        return JSONResponse({"error": f"Could not read tab {tab!r}"}, status_code=500)

    total_rows = len(all_rows)

    if "last_n" in params:
        try:
            n = int(params["last_n"])
        except ValueError:
            return JSONResponse({"error": "last_n must be an integer"}, status_code=400)
        start_row = max(2, total_rows - n + 1)
        end_row   = total_rows
    else:
        try:
            start_row = int(params.get("start_row", "2"))
            end_row   = int(params.get("end_row", str(total_rows)))
        except ValueError:
            return JSONResponse({"error": "start_row / end_row must be integers"}, status_code=400)
        start_row = max(2, start_row)
        end_row   = min(end_row, total_rows)

    summary = {
        "tab": tab,
        "field": "country",
        "source": "phone_prefix",
        "target_col": target_col,
        "start_row": start_row,
        "end_row": end_row,
        "dry_run": dry_run,
        "total_rows_in_sheet": total_rows,
        "rows_processed": 0,
        "rows_filled": 0,
        "rows_no_phone": 0,
        "rows_unknown_prefix": 0,
        "write_success": None,
        "write_error": "",
        "details": [],
    }

    target_idx = ord(target_col) - ord("A")
    pending_writes = []

    for row_num in range(start_row, end_row + 1):
        row_idx = row_num - 1
        row = all_rows[row_idx] if row_idx < len(all_rows) else []
        email = str(row[email_col_idx] or "").strip() if len(row) > email_col_idx else ""
        phone = str(row[phone_col_idx] or "").strip() if len(row) > phone_col_idx else ""
        current_in_sheet = str(row[target_idx]).strip() if len(row) > target_idx else ""

        summary["rows_processed"] += 1

        if not phone:
            summary["rows_no_phone"] += 1
            summary["details"].append({
                "row": row_num, "email": email, "status": "no_phone",
                "current_in_sheet": current_in_sheet,
            })
            continue

        country = _country_from_phone(phone)

        if not country:
            summary["rows_unknown_prefix"] += 1
            summary["details"].append({
                "row": row_num, "email": email, "phone": phone,
                "status": "unknown_prefix", "current_in_sheet": current_in_sheet,
            })
            continue

        if not dry_run:
            pending_writes.append({
                "range": f"{target_col}{row_num}",
                "values": [[country]],
            })

        summary["rows_filled"] += 1
        summary["details"].append({
            "row": row_num,
            "email": email,
            "phone": phone,
            "status": "ok",
            "country": country,
            "current_in_sheet": current_in_sheet,
        })

    if not dry_run and pending_writes:
        ok, err = sheets_batch_update_ranges(pending_writes, tab=tab)
        summary["write_success"] = ok
        summary["write_error"] = err

    return JSONResponse(summary)


@app.post("/admin/tag-contacts")
async def tag_contacts(request: Request):
    """
    Apply one or more tags to a batch of contacts (looked up by email in GHL).

    POST body:
      {"emails": ["a@b.com", "c@d.com"], "tags": ["ss20livecall"]}
      "tags" can also be a single string.
    """
    if not GHL_TOKEN:
        return JSONResponse({"error": "GHL_TOKEN not configured"}, status_code=500)

    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Invalid JSON body"}, status_code=400)

    emails       = body.get("emails") or []
    tags_to_add  = body.get("tags") or []
    if isinstance(tags_to_add, str):
        tags_to_add = [tags_to_add]
    if not emails or not tags_to_add:
        return JSONResponse({"error": "Need both 'emails' (list) and 'tags' (list or string)"}, status_code=400)

    results = {"tagged": [], "not_found": [], "errors": []}

    for raw_email in emails:
        email = (raw_email or "").strip().lower()
        if not email:
            continue
        contact = ghl_find_contact_by_email(email)
        contact_id = (contact or {}).get("id", "")
        if not contact_id:
            results["not_found"].append(email)
            continue

        try:
            r = http_requests.post(
                f"{GHL_BASE_URL}/contacts/{contact_id}/tags",
                json={"tags": tags_to_add},
                headers={
                    "Authorization": f"Bearer {GHL_TOKEN}",
                    "Version": "2021-07-28",
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
                timeout=10,
            )
            if r.status_code in (200, 201):
                results["tagged"].append({"email": email, "id": contact_id})
                logger.info(f"Tagged {email} ({contact_id}) with {tags_to_add}")
            else:
                results["errors"].append({
                    "email": email,
                    "status": r.status_code,
                    "body": r.text[:300],
                })
                logger.error(f"Tag failed for {email}: HTTP {r.status_code} {r.text[:200]}")
        except Exception as e:
            results["errors"].append({"email": email, "error": str(e)[:300]})
            logger.error(f"Tag exception for {email}: {e}")

    return JSONResponse({
        "requested": len(emails),
        "tags": tags_to_add,
        "tagged_count": len(results["tagged"]),
        "not_found_count": len(results["not_found"]),
        "error_count": len(results["errors"]),
        "details": results,
    })


def _col_letter_to_idx(col: str) -> int:
    """Convert a Google Sheets column letter (or letters, e.g. AA) to a 0-based index."""
    idx = 0
    for c in col.upper():
        idx = idx * 26 + (ord(c) - ord("A") + 1)
    return idx - 1


@app.post("/admin/backfill-monthly-revenue")
async def backfill_monthly_revenue(request: Request):
    """
    Backfill column AA ('SOB' — Stage of Business) on Sales Calls by looking
    up each row's email in GHL and pulling the value of the
    'what_is_your_current_monthly_revenue' custom field.

    Query params: start_row, end_row, last_n, dry_run, verbose — same meaning
    as the other backfill endpoints.
    """
    params = dict(request.query_params)
    tab          = params.get("tab", "Sales Calls")
    dry_run      = params.get("dry_run", "true").lower() != "false"
    verbose      = params.get("verbose", "false").lower() == "true"
    only_missing = params.get("only_missing", "false").lower() == "true"
    try_phone    = params.get("try_phone", "true").lower() != "false"

    if not GHL_TOKEN:
        return JSONResponse({"error": "GHL_TOKEN not configured"}, status_code=500)

    if tab != "Sales Calls":
        return JSONResponse({"error": f"Monthly Revenue backfill not wired up for tab {tab!r}"}, status_code=400)

    target_col    = "AA"
    email_col_idx = COL["Email"]
    phone_col_idx = COL["Phone"]
    range_str     = "A:AA"

    all_rows = sheets_read_all(tab=tab, range_str=range_str)
    if not all_rows:
        return JSONResponse({"error": f"Could not read tab {tab!r}"}, status_code=500)

    total_rows = len(all_rows)

    if "last_n" in params:
        try:
            n = int(params["last_n"])
        except ValueError:
            return JSONResponse({"error": "last_n must be an integer"}, status_code=400)
        start_row = max(2, total_rows - n + 1)
        end_row   = total_rows
    else:
        try:
            start_row = int(params.get("start_row", "2"))
            end_row   = int(params.get("end_row", str(total_rows)))
        except ValueError:
            return JSONResponse({"error": "start_row / end_row must be integers"}, status_code=400)
        start_row = max(2, start_row)
        end_row   = min(end_row, total_rows)

    summary = {
        "tab": tab,
        "field": "monthly_revenue",
        "target_col": target_col,
        "start_row": start_row,
        "end_row": end_row,
        "dry_run": dry_run,
        "only_missing": only_missing,
        "try_phone": try_phone,
        "total_rows_in_sheet": total_rows,
        "rows_processed": 0,
        "rows_skipped_already_filled": 0,
        "rows_filled": 0,
        "rows_matched_by_email": 0,
        "rows_matched_by_phone": 0,
        "rows_no_email_or_phone": 0,
        "rows_no_ghl_match": 0,
        "rows_no_revenue_data": 0,
        "write_success": None,
        "write_error": "",
        "details": [],
    }

    target_idx = _col_letter_to_idx(target_col)
    pending_writes = []

    for row_num in range(start_row, end_row + 1):
        row_idx = row_num - 1
        row = all_rows[row_idx] if row_idx < len(all_rows) else []
        email = str(row[email_col_idx] or "").strip() if len(row) > email_col_idx else ""
        phone = str(row[phone_col_idx] or "").strip() if len(row) > phone_col_idx else ""
        current_in_sheet = str(row[target_idx]).strip() if len(row) > target_idx else ""

        summary["rows_processed"] += 1

        if only_missing and current_in_sheet:
            summary["rows_skipped_already_filled"] += 1
            continue

        if not email and not phone:
            summary["rows_no_email_or_phone"] += 1
            summary["details"].append({"row": row_num, "status": "no_email_or_phone", "current_in_sheet": current_in_sheet})
            continue

        contact = {}
        match_method = ""
        if email:
            contact = ghl_find_contact_by_email(email)
            if contact:
                match_method = "email"
                summary["rows_matched_by_email"] += 1

        revenue = _extract_monthly_revenue(contact) if contact else ""

        # If the email-matched contact has no SOB, try phone — often there's a
        # duplicate GHL record under the phone that has the field filled in.
        if try_phone and phone and not revenue:
            phone_contact = ghl_find_contact_by_phone(phone)
            if phone_contact:
                phone_revenue = _extract_monthly_revenue(phone_contact)
                if phone_revenue:
                    contact = phone_contact
                    revenue = phone_revenue
                    match_method = "phone" if not match_method else "email_then_phone"
                    summary["rows_matched_by_phone"] += 1
                elif not contact:
                    # No email match at all — still count phone match even if SOB is empty
                    contact = phone_contact
                    match_method = "phone"
                    summary["rows_matched_by_phone"] += 1

        if not contact:
            summary["rows_no_ghl_match"] += 1
            summary["details"].append({
                "row": row_num, "email": email, "phone": phone,
                "status": "no_ghl_match", "current_in_sheet": current_in_sheet,
            })
            continue

        if not revenue:
            entry = {
                "row": row_num, "email": email, "phone": phone,
                "match_method": match_method,
                "status": "no_revenue_data", "current_in_sheet": current_in_sheet,
            }
            if verbose:
                cfs = contact.get("customFields", []) or []
                # Sample the first few custom fields with their identifying keys
                sample = []
                if isinstance(cfs, list):
                    for cf in cfs[:8]:
                        if isinstance(cf, dict):
                            sample.append({
                                "id": cf.get("id"),
                                "key": cf.get("key") or cf.get("fieldKey") or cf.get("name"),
                                "value_preview": str(cf.get("value") or "")[:80],
                            })
                entry["custom_fields_sample"] = sample
            summary["rows_no_revenue_data"] += 1
            summary["details"].append(entry)
            continue

        if not dry_run:
            pending_writes.append({
                "range": f"{target_col}{row_num}",
                "values": [[revenue]],
            })

        summary["rows_filled"] += 1
        summary["details"].append({
            "row": row_num,
            "email": email,
            "phone": phone,
            "match_method": match_method,
            "status": "ok",
            "revenue": revenue,
            "current_in_sheet": current_in_sheet,
        })

    if not dry_run and pending_writes:
        ok, err = sheets_batch_update_ranges(pending_writes, tab=tab)
        summary["write_success"] = ok
        summary["write_error"] = err

    return JSONResponse(summary)


@app.get("/admin/list-custom-fields")
async def admin_list_custom_fields():
    """Return every custom field defined on the GHL location.

    Used to discover the internal `id` of a merge field (contact payloads
    reference custom fields by id only, not by fieldKey/name), so we can add
    it to CUSTOM_FIELD_CONFIG.
    """
    fields = list_ghl_custom_fields()
    simplified = []
    for f in fields:
        if not isinstance(f, dict):
            continue
        simplified.append({
            "id":        f.get("id"),
            "name":      f.get("name"),
            "fieldKey":  f.get("fieldKey"),
            "dataType":  f.get("dataType"),
            "model":     f.get("model"),
        })
    return {"count": len(simplified), "fields": simplified}


@app.post("/admin/backfill-custom-fields")
async def admin_backfill_custom_fields(
    dry_run:      bool = True,
    verbose:      bool = False,
    only_missing: bool = True,
    try_phone:    bool = True,
    last_n:       int  = 0,
    start_row:    int  = 2,
    end_row:      int  = 0,
):
    """Generic multi-field backfill driven by CUSTOM_FIELD_CONFIG.

    For each Sales Calls row, look up the GHL contact (email first, phone
    fallback) and write every configured custom field into its target column.

    - only_missing=True → skip a cell that already has a value
    - try_phone=True    → if email match returns a contact with no target
                          data, try phone; prefer whichever contact has data
    """
    if not CUSTOM_FIELD_CONFIG:
        return JSONResponse({"error": "CUSTOM_FIELD_CONFIG is empty"}, status_code=400)

    tab = "Sales Calls"
    max_col = max((cf["column"] for cf in CUSTOM_FIELD_CONFIG), key=_col_letter_to_idx)
    range_str = f"A:{max_col}"

    rows = sheets_read_all(tab=tab, range_str=range_str) or []
    if not rows:
        return {"error": "no rows read from sheet"}

    data_rows = rows[1:]
    total_data_rows = len(data_rows)

    first_row = max(2, start_row)
    last_row  = end_row if end_row else (total_data_rows + 1)
    if last_n and last_n > 0:
        first_row = max(first_row, (total_data_rows + 1) - last_n + 1)

    email_idx = COL["Email"]
    phone_idx = COL["Phone"]

    col_lookup = [(cf["column"], _col_letter_to_idx(cf["column"]), cf["id"], cf["label"])
                  for cf in CUSTOM_FIELD_CONFIG]

    per_field_counts = {cf["label"]: 0 for cf in CUSTOM_FIELD_CONFIG}
    summary = {
        "dry_run":       dry_run,
        "tab":           tab,
        "range":         range_str,
        "config":        [{"label": cf["label"], "column": cf["column"], "id": cf["id"]} for cf in CUSTOM_FIELD_CONFIG],
        "scanned":       0,
        "matched_email": 0,
        "matched_phone": 0,
        "no_contact":    0,
        "rows_written":  0,
        "cells_written": 0,
        "per_field":     per_field_counts,
        "samples":       [] if verbose else None,
    }

    updates = []  # (row, col_letter, value)

    def _contact_has_any_target(c):
        if not c:
            return False
        for _col, _idx, fid, _label in col_lookup:
            if _extract_custom_field(c, fid):
                return True
        return False

    for i, row in enumerate(data_rows):
        actual_row = i + 2
        if actual_row < first_row or actual_row > last_row:
            continue
        summary["scanned"] += 1

        email = (row[email_idx] if len(row) > email_idx else "").strip()
        phone = (row[phone_idx] if len(row) > phone_idx else "").strip()

        contact = None
        matched_via = None
        if email:
            contact = ghl_find_contact_by_email(email)
            if contact:
                matched_via = "email"

        if try_phone and phone and not _contact_has_any_target(contact):
            phone_contact = ghl_find_contact_by_phone(phone)
            if phone_contact and _contact_has_any_target(phone_contact):
                contact = phone_contact
                matched_via = "phone"
            elif phone_contact and not contact:
                contact = phone_contact
                matched_via = "phone"

        if not contact:
            summary["no_contact"] += 1
            if verbose and summary["samples"] is not None and len(summary["samples"]) < 25:
                summary["samples"].append({"row": actual_row, "email": email, "phone": phone, "matched": None})
            continue

        if matched_via == "email":
            summary["matched_email"] += 1
        elif matched_via == "phone":
            summary["matched_phone"] += 1

        row_wrote_anything = False
        sample = {"row": actual_row, "email": email, "matched": matched_via, "wrote": {}}
        for col_letter, col_idx, fid, label in col_lookup:
            val = _extract_custom_field(contact, fid)
            if not val:
                continue
            existing = (row[col_idx] if len(row) > col_idx else "").strip()
            if only_missing and existing:
                continue
            updates.append((actual_row, col_letter, val))
            per_field_counts[label] += 1
            summary["cells_written"] += 1
            row_wrote_anything = True
            sample["wrote"][label] = val[:80]

        if row_wrote_anything:
            summary["rows_written"] += 1
        if verbose and summary["samples"] is not None and len(summary["samples"]) < 25:
            summary["samples"].append(sample)

    if not dry_run and updates:
        batch = [{"range": f"{col}{row}", "values": [[value]]} for row, col, value in updates]
        CHUNK = 200
        for start in range(0, len(batch), CHUNK):
            chunk = batch[start:start+CHUNK]
            ok, err = sheets_batch_update_ranges(chunk, tab=tab)
            if not ok:
                summary["write_error"] = err
                summary["write_success"] = False
                return JSONResponse(summary)
        summary["write_success"] = True

    return JSONResponse(summary)


@app.post("/admin/test-noshow-sync")
async def admin_test_noshow_sync(request: Request):
    """Probe the Layer-2 noshow sync end-to-end.

    Body: {"email": "...", "dry_run": true|false, "apply": true|false}

    - dry_run=true (default): fetches /contacts/{id}/appointments, picks the
      candidate past appointment, and returns the raw list + which one would
      get PATCHed. Does NOT call the PATCH.
    - dry_run=false: calls ghl_mark_latest_appointment_noshow() end-to-end.
    """
    try:
        body = await request.json()
    except Exception:
        body = {}
    email   = (body.get("email") or "").strip()
    dry_run = bool(body.get("dry_run", True))
    if not email:
        return JSONResponse({"error": "email required"}, status_code=400)
    if not GHL_TOKEN:
        return JSONResponse({"error": "GHL_TOKEN not configured"}, status_code=500)

    contact = ghl_find_contact_by_email(email)
    if not contact:
        return JSONResponse({"error": f"no GHL contact for {email}"}, status_code=404)
    contact_id = contact.get("id") or contact.get("contactId")

    headers = {
        "Authorization": f"Bearer {GHL_TOKEN}",
        "Version": "2021-07-28",
        "Accept": "application/json",
    }
    out = {"email": email, "contact_id": contact_id, "dry_run": dry_run}

    # Try multiple GHL endpoints/param shapes and return raw responses.
    from datetime import datetime, timezone, timedelta
    now = datetime.now(timezone.utc)
    start_ms = int((now - timedelta(days=365)).timestamp() * 1000)
    end_ms   = int((now + timedelta(days=180)).timestamp() * 1000)
    start_iso = (now - timedelta(days=365)).isoformat().replace("+00:00","Z")
    end_iso   = (now + timedelta(days=180)).isoformat().replace("+00:00","Z")

    attempts = [
        ("contacts_appointments_ms",  f"{GHL_BASE_URL}/contacts/{contact_id}/appointments",
         {"startTime": start_ms, "endTime": end_ms, "locationId": GHL_LOCATION_ID}),
        ("contacts_appointments_iso", f"{GHL_BASE_URL}/contacts/{contact_id}/appointments",
         {"startTime": start_iso, "endTime": end_iso, "locationId": GHL_LOCATION_ID}),
        ("calendars_events",          f"{GHL_BASE_URL}/calendars/events",
         {"startTime": start_ms, "endTime": end_ms, "locationId": GHL_LOCATION_ID, "contactId": contact_id}),
        ("contacts_appointments_bare", f"{GHL_BASE_URL}/contacts/{contact_id}/appointments", {}),
    ]

    out["attempts"] = []
    events = []
    for label, url, params in attempts:
        try:
            r = http_requests.get(url, params=params, headers=headers, timeout=15)
            body = r.json() if r.headers.get("content-type","").startswith("application/json") else r.text[:800]
            att = {"label": label, "url": url, "status": r.status_code}
            if isinstance(body, dict):
                att["keys"] = sorted(body.keys())
                arr = body.get("events") or body.get("appointments") or []
                att["count"] = len(arr) if isinstance(arr, list) else 0
                if arr and not events:
                    events = arr  # take the first non-empty
                # Include a peek at the raw body if empty (for debugging)
                if att["count"] == 0:
                    att["raw"] = str(body)[:600]
            else:
                att["raw"] = str(body)[:600]
            out["attempts"].append(att)
        except Exception as e:
            out["attempts"].append({"label": label, "url": url, "error": str(e)[:300]})

    out["list_status"] = "see attempts"
    out["event_count"] = len(events)
    out["events"] = [{
        "id": e.get("id"), "startTime": e.get("startTime"),
        "appointmentStatus": e.get("appointmentStatus"),
        "calendarId": e.get("calendarId"), "title": e.get("title"),
    } for e in events if isinstance(e, dict)][:20]

    # Determine what the helper WOULD do
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)
    def parse_iso(s):
        try: return datetime.fromisoformat(str(s).replace("Z","+00:00"))
        except: return None
    past = [(parse_iso(e.get("startTime")), e) for e in events if isinstance(e, dict)]
    past = [(t, e) for t, e in past if t and t <= now]
    past.sort(key=lambda t: t[0], reverse=True)
    if past:
        target = past[0][1]
        out["would_patch"] = {"id": target.get("id"), "startTime": target.get("startTime"),
                              "currentStatus": target.get("appointmentStatus")}
    else:
        out["would_patch"] = None

    if not dry_run:
        ok, msg = ghl_mark_latest_appointment_noshow(contact_id)
        out["patch_ok"] = ok
        out["patch_msg"] = msg

    return JSONResponse(out)


@app.get("/admin/debug-ghl-opportunities")
async def admin_debug_ghl_opportunities(email: str = ""):
    """Debug: dump raw GHL responses for a given contact.

    Hits the contact endpoint, then searches opportunities for that contact,
    then fetches each opportunity by id and returns everything. Used to
    inspect whether GHL exposes stage-change history in any of these payloads.
    """
    if not email:
        return JSONResponse({"error": "email query param required"}, status_code=400)
    if not GHL_TOKEN:
        return JSONResponse({"error": "GHL_TOKEN not configured"}, status_code=500)

    headers = {
        "Authorization": f"Bearer {GHL_TOKEN}",
        "Version": "2021-07-28",
        "Accept": "application/json",
    }

    out = {"email": email}

    contact = ghl_find_contact_by_email(email)
    if not contact:
        out["contact"] = None
        return JSONResponse(out)

    contact_id = contact.get("id") or contact.get("contactId") or ""
    out["contact"] = {
        "id":         contact_id,
        "email":      contact.get("email"),
        "createdAt":  contact.get("dateAdded") or contact.get("createdAt"),
        "updatedAt":  contact.get("dateUpdated") or contact.get("updatedAt"),
        "tags":       contact.get("tags"),
    }

    # Search opportunities for this contact
    try:
        r = http_requests.get(
            f"{GHL_BASE_URL}/opportunities/search",
            params={"location_id": GHL_LOCATION_ID, "contact_id": contact_id, "limit": 20},
            headers=headers,
            timeout=15,
        )
        out["opportunities_search_status"] = r.status_code
        out["opportunities_search_raw"] = r.json() if r.headers.get("content-type","").startswith("application/json") else r.text[:2000]
    except Exception as e:
        out["opportunities_search_error"] = str(e)[:300]

    # Also try individual opportunity GET for each opp we found
    opps = []
    try:
        raw = out.get("opportunities_search_raw", {})
        if isinstance(raw, dict):
            opps = raw.get("opportunities") or raw.get("data") or []
    except Exception:
        pass

    out["opportunity_details"] = []
    for opp in opps[:5]:
        opp_id = opp.get("id") if isinstance(opp, dict) else None
        if not opp_id:
            continue
        try:
            r = http_requests.get(
                f"{GHL_BASE_URL}/opportunities/{opp_id}",
                headers=headers,
                timeout=15,
            )
            body = r.json() if r.headers.get("content-type","").startswith("application/json") else r.text[:2000]
            out["opportunity_details"].append({"id": opp_id, "status": r.status_code, "body": body})
        except Exception as e:
            out["opportunity_details"].append({"id": opp_id, "error": str(e)[:300]})

    return JSONResponse(out)


@app.post("/admin/restore-no-shows")
async def admin_restore_no_shows(request: Request):
    """Restore G/H on Sales Calls for a list of emails.

    Body: {"emails": [...], "target_status": "No-Show"|"Cancelled",
           "dry_run": true, "force": false}

    Writes G=target_status, H=target_status (mirroring the pipeline_no_show
    and pipeline_cancelled webhook behaviour).

    Safety: by default only touches rows whose current state matches the LTF
    bug signature — G='Showed' AND H='Maybe'. Any other current state is
    skipped (protects legitimate closes / re-shows). Set force=true to
    override; also protects rows already showing target_status.
    """
    try:
        body = await request.json()
    except Exception:
        body = {}

    emails_in     = body.get("emails") or []
    target_status = (body.get("target_status") or "No-Show").strip()
    dry_run       = bool(body.get("dry_run", True))
    force         = bool(body.get("force", False))
    if target_status not in ("No-Show", "Cancelled"):
        return JSONResponse({"error": "target_status must be 'No-Show' or 'Cancelled'"}, status_code=400)

    if not isinstance(emails_in, list) or not emails_in:
        return JSONResponse({"error": "body must include 'emails' as a non-empty list"}, status_code=400)

    tab = "Sales Calls"
    rows = sheets_read_all(tab=tab, range_str="A:H") or []
    if not rows:
        return JSONResponse({"error": "no rows read from sheet"}, status_code=500)

    email_idx  = COL["Email"]
    showed_idx = COL["Showed"]
    closed_idx = COL["Closed"]

    # Build email → row-number index (1-indexed sheet rows). If a duplicate
    # email exists across multiple rows, we only restore the FIRST one to
    # avoid touching later bookings.
    email_to_row = {}
    for i, r in enumerate(rows[1:], start=2):
        if len(r) <= email_idx:
            continue
        e = (r[email_idx] or "").strip().lower()
        if not e or e in email_to_row:
            continue
        email_to_row[e] = i

    summary = {
        "dry_run":   dry_run,
        "force":     force,
        "requested": len(emails_in),
        "matched":   0,
        "restored":  0,
        "skipped_no_row":    [],
        "skipped_bad_state": [],
        "already_ok":        [],
        "restored_rows":     [],
        "write_success":     None,
        "write_error":       "",
    }

    to_write = []  # list of (row, "G"|"H", value)

    for raw in emails_in:
        email = (raw or "").strip().lower()
        if not email:
            continue
        row_num = email_to_row.get(email)
        if not row_num:
            summary["skipped_no_row"].append(raw)
            continue
        summary["matched"] += 1
        r = rows[row_num - 1]
        curr_showed = (r[showed_idx] if len(r) > showed_idx else "").strip()
        curr_closed = (r[closed_idx] if len(r) > closed_idx else "").strip()

        if curr_showed == target_status and curr_closed == target_status:
            summary["already_ok"].append({"email": raw, "row": row_num})
            continue

        # Bug signature: G='Showed' AND H='Maybe'. Skip anything else unless force=true.
        if not force and (curr_showed != "Showed" or curr_closed != "Maybe"):
            summary["skipped_bad_state"].append({
                "email": raw, "row": row_num,
                "showed": curr_showed, "closed": curr_closed,
            })
            continue

        to_write.append((row_num, "G", target_status))
        to_write.append((row_num, "H", target_status))
        summary["restored_rows"].append({"email": raw, "row": row_num,
                                         "from": [curr_showed, curr_closed],
                                         "to": target_status})
        summary["restored"] += 1

    if not dry_run and to_write:
        batch = [{"range": f"{col}{row}", "values": [[val]]} for row, col, val in to_write]
        CHUNK = 200
        for start in range(0, len(batch), CHUNK):
            chunk = batch[start:start+CHUNK]
            ok, err = sheets_batch_update_ranges(chunk, tab=tab)
            if not ok:
                summary["write_error"] = err
                summary["write_success"] = False
                return JSONResponse(summary)
        summary["write_success"] = True

    return JSONResponse(summary)


@app.get("/health")
async def health():
    sa_configured             = bool(GOOGLE_SA_JSON)
    ghl_configured            = bool(GHL_TOKEN)
    stripe_configured         = bool(STRIPE_API_KEY)
    stripe_webhook_configured = bool(STRIPE_WEBHOOK_SECRET)
    fathom_secrets_count      = len(_fathom_secrets())
    return {
        "status": "healthy",
        "timestamp": datetime.now(AEST).isoformat(),
        "google_sheets_auth":     "configured" if sa_configured             else "MISSING — set GOOGLE_SERVICE_ACCOUNT_JSON",
        "ghl_token":              "configured" if ghl_configured            else "MISSING — set GHL_TOKEN",
        "stripe_api_key":         "configured" if stripe_configured         else "MISSING — set STRIPE_API_KEY",
        "stripe_webhook_secret":  "configured" if stripe_webhook_configured else "MISSING — set STRIPE_WEBHOOK_SECRET",
        "fathom_webhook_secrets": f"{fathom_secrets_count} configured"      if fathom_secrets_count    else "MISSING — set FATHOM_WEBHOOK_SECRETS",
        "thrivecart_secret":      "configured" if THRIVECART_SECRET         else "MISSING — set THRIVECART_SECRET",
    }


@app.get("/")
async def root():
    return {
        "service": "GHL + Stripe + Fathom Webhook Receiver",
        "version": "1.8.0",
        "stripe_webhook_endpoint": "POST /stripe-webhook",
        "fathom_webhook_endpoint": "POST /fathom-webhook",
        "triage_booked_endpoint": "POST /triage-booked",
        "triage_cancelled_endpoint": "POST /triage-cancelled",
        "triage_lost_endpoint": "POST /triage-lost",
        "triage_status_endpoint": "POST /triage-status",
        "triage_pipeline_endpoint": "POST /triage-pipeline",
        "zoom_register_endpoint": "POST /zoom-register",
        "zoom_register_usa_endpoint": "POST /zoom-register-usa",
        "zoom_register_uk_endpoint": "POST /zoom-register-uk",
        "health_endpoint": "GET /health",
    }

# ─── Main ─────────────────────────────────────────────────────

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_level="info")
