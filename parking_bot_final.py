from __future__ import annotations

import os
import hmac
import time
import json
import re
import sqlite3
from contextlib import asynccontextmanager, closing
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Optional, List
from zoneinfo import ZoneInfo

from apscheduler.schedulers.background import BackgroundScheduler
from fastapi import FastAPI, Request, BackgroundTasks, HTTPException
from fastapi.responses import PlainTextResponse
from slack_bolt import App
from slack_bolt.adapter.fastapi import SlackRequestHandler


# -----------------------------
# Environment
# -----------------------------
SLACK_BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN", "")
SLACK_SIGNING_SECRET = os.getenv("SLACK_SIGNING_SECRET", "")
PARKING_TIMEZONE = os.getenv("PARKING_TIMEZONE", "America/Vancouver")
RESET_CRON_DAYS = "mon-fri,sun"
DATABASE_PATH = os.getenv("DATABASE_PATH", "/data/parking.db")
PARKING_CHANNEL_ID = os.getenv("PARKING_CHANNEL_ID", "")
BOARD_TS_FILE = os.getenv("BOARD_TS_FILE", "/data/board_ts.txt")

if not SLACK_BOT_TOKEN or not SLACK_SIGNING_SECRET:
    raise RuntimeError("SLACK_BOT_TOKEN and SLACK_SIGNING_SECRET must be set")


# -----------------------------
# IDs and spot names
# -----------------------------
RANDY_ID = "U1HMCS77V"
KYLIE_ID = "UR0JZ0GR0"

M1 = "M1"
M2 = "M2"
P1 = "P1"
P2 = "P2"
P3 = "P3"
T1 = "T1"

SPOT_ORDER = [M1, M2, P1, P2, P3, T1]

DISPLAY_SPOT_NAMES = {
    "M1": "M1-#02",
    "M2": "M2-#11",
    "P1": "P1-#08",
    "P2": "P2-#45",
    "P3": "P3-#48",
    "T1": "T1-#43",
}

DISPLAY_NAMES = {
    RANDY_ID: "Randy Egan",
    KYLIE_ID: "Kylie Kumar",
}
USER_NAME_CACHE = {}

MANAGEMENT_DEFAULTS = {
    RANDY_ID: M1,
    KYLIE_ID: M2,
}

CINOVA_GROUP_KEY = "cinova"
DEFAULT_T1_HELD_MESSAGE = "Held for Cinova users"


# -----------------------------
# Slack app
# -----------------------------
slack_app = App(token=SLACK_BOT_TOKEN, signing_secret=SLACK_SIGNING_SECRET)
handler = SlackRequestHandler(slack_app)
scheduler: Optional[BackgroundScheduler] = None


# -----------------------------
# Models
# -----------------------------
@dataclass
class SpotRecord:
    spot_id: str
    state: str
    reserved_for_user_id: Optional[str]
    held_for_user_id: Optional[str]
    held_for_group: Optional[str]


@dataclass
class ReservationDayRecord:
    reservation_date: str
    spot_id: str
    status: str
    user_id: Optional[str]
    source: str
    created_at: str
    updated_at: str


# -----------------------------
# Helpers
# -----------------------------
def local_now() -> datetime:
    return datetime.now(ZoneInfo(PARKING_TIMEZONE))


def booking_day_text() -> str:
    now = local_now()

    if now.hour < 17:
        return "today"

    if now.weekday() in [4, 5, 6]:
        return "Monday"

    return "tomorrow"


def parking_date() -> str:
    now = local_now()
    target_date = now.date()

    if now.hour >= 17:
        if now.weekday() == 4:
            target_date = target_date + timedelta(days=3)
        elif now.weekday() == 5:
            target_date = target_date + timedelta(days=2)
        elif now.weekday() == 6:
            target_date = target_date + timedelta(days=1)
        else:
            target_date = target_date + timedelta(days=1)

    return target_date.isoformat()


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DATABASE_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    with closing(get_db()) as conn:
        cur = conn.cursor()

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS reservations (
                spot_id TEXT PRIMARY KEY,
                state TEXT NOT NULL,
                reserved_for_user_id TEXT,
                held_for_user_id TEXT,
                held_for_group TEXT,
                updated_at TEXT NOT NULL
            )
            """
        )

        # Notification preferences were removed; discard the obsolete table
        # when upgrading an existing database.
        cur.execute("DROP TABLE IF EXISTS user_prefs")

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS management_away (
                slack_user_id TEXT PRIMARY KEY,
                start_date TEXT NOT NULL,
                end_date TEXT NOT NULL
            )
            """
        )

        # Parking v2 stores dated reservations alongside the current-state table.
        # Existing production reads and writes continue to use `reservations`.
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS reservation_days (
                reservation_date TEXT NOT NULL,
                spot_id TEXT NOT NULL,
                status TEXT NOT NULL CHECK (
                    status IN ('open', 'reserved', 'held_user', 'held_group')
                ),
                user_id TEXT,
                source TEXT NOT NULL DEFAULT 'manual',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (reservation_date, spot_id)
            )
            """
        )

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS app_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            )
            """
        )

        cur.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_reservation_days_user_date
            ON reservation_days (user_id, reservation_date)
            """
        )

        now = local_now().isoformat()

        defaults = {
            M1: ("reserved", RANDY_ID, None, None),
            M2: ("reserved", KYLIE_ID, None, None),
            P1: ("open", None, None, None),
            P2: ("open", None, None, None),
            P3: ("open", None, None, None),
            T1: ("held_group", None, None, CINOVA_GROUP_KEY),
        }

        for spot_id in SPOT_ORDER:
            row = cur.execute(
                "SELECT spot_id FROM reservations WHERE spot_id = ?",
                (spot_id,),
            ).fetchone()

            if row is None:
                state, reserved_for_user_id, held_for_user_id, held_for_group = defaults[spot_id]
                cur.execute(
                    """
                    INSERT INTO reservations (
                        spot_id, state, reserved_for_user_id,
                        held_for_user_id, held_for_group, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        spot_id,
                        state,
                        reserved_for_user_id,
                        held_for_user_id,
                        held_for_group,
                        now,
                    ),
                )

        conn.commit()


def apply_v2_weekend_migration() -> None:
    """Open legacy management defaults once when v2 first runs on a weekend."""
    if local_now().weekday() not in (5, 6):
        return

    with closing(get_db()) as conn:
        applied = conn.execute(
            "SELECT value FROM app_meta WHERE key = 'v2_weekend_migration'"
        ).fetchone()

        if applied:
            return

        now = local_now().isoformat()
        conn.execute(
            """
            UPDATE reservations
            SET state = 'open', reserved_for_user_id = NULL,
                held_for_user_id = NULL, held_for_group = NULL, updated_at = ?
            WHERE (spot_id = ? AND state = 'reserved' AND reserved_for_user_id = ?)
               OR (spot_id = ? AND state = 'reserved' AND reserved_for_user_id = ?)
            """,
            (now, M1, RANDY_ID, M2, KYLIE_ID),
        )
        conn.execute(
            """
            INSERT INTO app_meta (key, value) VALUES ('v2_weekend_migration', ?)
            """,
            (now,),
        )
        conn.commit()


def get_app_meta(key: str, default: str) -> str:
    with closing(get_db()) as conn:
        row = conn.execute(
            "SELECT value FROM app_meta WHERE key = ?",
            (key,),
        ).fetchone()

    return row["value"] if row else default


def set_app_meta(key: str, value: str) -> None:
    with closing(get_db()) as conn:
        conn.execute(
            """
            INSERT INTO app_meta (key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (key, value),
        )
        conn.commit()


def t1_held_message() -> str:
    return get_app_meta("t1_held_message", DEFAULT_T1_HELD_MESSAGE)


def set_t1_control(status: str, message: Optional[str] = None) -> None:
    if status == "open":
        set_spot_state(T1, "open")
        return

    if status != "held":
        raise ValueError("T1 status must be open or held")

    cleaned_message = (message or "").strip()
    if not cleaned_message:
        raise ValueError("A held message is required")

    set_app_meta("t1_held_message", cleaned_message[:150])
    set_spot_state(T1, "held_group", held_for_group=CINOVA_GROUP_KEY)


def normalize_reservation_date(value: date | str) -> str:
    if isinstance(value, date):
        return value.isoformat()

    return date.fromisoformat(value).isoformat()


def get_reservation_day(
    reservation_date: date | str,
    spot_id: str,
) -> Optional[ReservationDayRecord]:
    day = normalize_reservation_date(reservation_date)

    with closing(get_db()) as conn:
        row = conn.execute(
            """
            SELECT reservation_date, spot_id, status, user_id, source,
                   created_at, updated_at
            FROM reservation_days
            WHERE reservation_date = ? AND spot_id = ?
            """,
            (day, spot_id),
        ).fetchone()

    if row is None:
        return None

    return ReservationDayRecord(
        reservation_date=row["reservation_date"],
        spot_id=row["spot_id"],
        status=row["status"],
        user_id=row["user_id"],
        source=row["source"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def get_reservation_days(reservation_date: date | str) -> List[ReservationDayRecord]:
    day = normalize_reservation_date(reservation_date)

    with closing(get_db()) as conn:
        rows = conn.execute(
            """
            SELECT reservation_date, spot_id, status, user_id, source,
                   created_at, updated_at
            FROM reservation_days
            WHERE reservation_date = ?
            ORDER BY CASE spot_id
                WHEN 'M1' THEN 1 WHEN 'M2' THEN 2 WHEN 'P1' THEN 3
                WHEN 'P2' THEN 4 WHEN 'P3' THEN 5 WHEN 'T1' THEN 6
                ELSE 99
            END
            """,
            (day,),
        ).fetchall()

    return [
        ReservationDayRecord(
            reservation_date=row["reservation_date"],
            spot_id=row["spot_id"],
            status=row["status"],
            user_id=row["user_id"],
            source=row["source"],
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )
        for row in rows
    ]


def set_reservation_day(
    reservation_date: date | str,
    spot_id: str,
    status: str,
    user_id: Optional[str] = None,
    source: str = "manual",
) -> None:
    day = normalize_reservation_date(reservation_date)
    now = local_now().isoformat()

    if spot_id not in SPOT_ORDER:
        raise ValueError(f"Unknown parking spot: {spot_id}")

    if status == "reserved" and not user_id:
        raise ValueError("Reserved days require a user_id")

    if status != "reserved" and user_id:
        raise ValueError("Only reserved days may have a user_id")

    with closing(get_db()) as conn:
        conn.execute(
            """
            INSERT INTO reservation_days (
                reservation_date, spot_id, status, user_id, source,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(reservation_date, spot_id)
            DO UPDATE SET status = excluded.status,
                          user_id = excluded.user_id,
                          source = excluded.source,
                          updated_at = excluded.updated_at
            """,
            (day, spot_id, status, user_id, source, now, now),
        )
        conn.commit()


def set_spot_state(
    spot_id: str,
    state: str,
    reserved_for_user_id: Optional[str] = None,
    held_for_user_id: Optional[str] = None,
    held_for_group: Optional[str] = None,
) -> None:
    with closing(get_db()) as conn:
        conn.execute(
            """
            UPDATE reservations
            SET state = ?,
                reserved_for_user_id = ?,
                held_for_user_id = ?,
                held_for_group = ?,
                updated_at = ?
            WHERE spot_id = ?
            """,
            (
                state,
                reserved_for_user_id,
                held_for_user_id,
                held_for_group,
                local_now().isoformat(),
                spot_id,
            ),
        )
        conn.commit()


def get_spot(spot_id: str) -> SpotRecord:
    with closing(get_db()) as conn:
        row = conn.execute(
            """
            SELECT spot_id, state, reserved_for_user_id, held_for_user_id, held_for_group
            FROM reservations
            WHERE spot_id = ?
            """,
            (spot_id,),
        ).fetchone()

    return SpotRecord(
        spot_id=row["spot_id"],
        state=row["state"],
        reserved_for_user_id=row["reserved_for_user_id"],
        held_for_user_id=row["held_for_user_id"],
        held_for_group=row["held_for_group"],
    )


def get_all_spots() -> List[SpotRecord]:
    with closing(get_db()) as conn:
        rows = conn.execute(
            """
            SELECT spot_id, state, reserved_for_user_id, held_for_user_id, held_for_group
            FROM reservations
            WHERE spot_id IN ('M1', 'M2', 'P1', 'P2', 'P3', 'T1')
            ORDER BY CASE spot_id
                WHEN 'M1' THEN 1
                WHEN 'M2' THEN 2
                WHEN 'P1' THEN 3
                WHEN 'P2' THEN 4
                WHEN 'P3' THEN 5
                WHEN 'T1' THEN 6
                ELSE 99
            END
            """
        ).fetchall()

    return [
        SpotRecord(
            spot_id=r["spot_id"],
            state=r["state"],
            reserved_for_user_id=r["reserved_for_user_id"],
            held_for_user_id=r["held_for_user_id"],
            held_for_group=r["held_for_group"],
        )
        for r in rows
    ]


def get_user_booked_spot(user_id: str) -> Optional[str]:
    with closing(get_db()) as conn:
        row = conn.execute(
            """
            SELECT spot_id
            FROM reservations
            WHERE state = 'reserved' AND reserved_for_user_id = ?
            LIMIT 1
            """,
            (user_id,),
        ).fetchone()

    return row["spot_id"] if row else None


def user_is_away(user_id: str) -> bool:
    target_date = parking_date()

    with closing(get_db()) as conn:
        row = conn.execute(
            """
            SELECT start_date, end_date
            FROM management_away
            WHERE slack_user_id = ?
            """,
            (user_id,),
        ).fetchone()

    if row is None:
        return False

    return row["start_date"] <= target_date <= row["end_date"]


def set_user_away(user_id: str, start_date: str, end_date: str) -> None:
    with closing(get_db()) as conn:
        conn.execute(
            """
            INSERT INTO management_away (slack_user_id, start_date, end_date)
            VALUES (?, ?, ?)
            ON CONFLICT(slack_user_id)
            DO UPDATE SET start_date = excluded.start_date,
                          end_date = excluded.end_date
            """,
            (user_id, start_date, end_date),
        )
        conn.commit()


def clear_user_away(user_id: str) -> None:
    with closing(get_db()) as conn:
        conn.execute(
            """
            DELETE FROM management_away
            WHERE slack_user_id = ?
            """,
            (user_id,),
        )
        conn.commit()


def clear_expired_away_dates() -> None:
    today = local_now().date().isoformat()

    with closing(get_db()) as conn:
        conn.execute(
            """
            DELETE FROM management_away
            WHERE end_date < ?
            """,
            (today,),
        )
        conn.commit()


def send_dm(user_id: str, text: str) -> None:
    try:
        slack_app.client.chat_postMessage(channel=user_id, text=text)
    except Exception:
        pass


def display_name_for_user(user_id: Optional[str]) -> str:
    """Return a plain first name for parking displays."""
    if not user_id:
        return "Unknown"

    configured_name = DISPLAY_NAMES.get(user_id)
    if configured_name:
        return configured_name.strip().split()[0]

    cached = USER_NAME_CACHE.get(user_id)
    if cached:
        return cached

    try:
        user = slack_app.client.users_info(user=user_id)["user"]
        profile = user.get("profile", {})
        full_name = (
            profile.get("first_name")
            or profile.get("display_name_normalized")
            or profile.get("display_name")
            or profile.get("real_name_normalized")
            or profile.get("real_name")
            or user.get("real_name")
            or user.get("name")
        )
        name = (
            full_name.strip().split()[0]
            if full_name and full_name.strip()
            else "Unknown"
        )
    except Exception:
        # Let Slack render its own user reference when profile lookup is not
        # available. This displays the workspace name instead of a raw ID and
        # still allows a later refresh to recover after a transient API error.
        return f"<@{user_id}>"

    if name != "Unknown":
        USER_NAME_CACHE[user_id] = name
    return name


# -----------------------------
# Live board message
# -----------------------------
def save_board_ts(ts: str) -> None:
    try:
        with open(BOARD_TS_FILE, "w") as f:
            f.write(ts)
    except Exception as e:
        print(f"Could not save board ts: {e}", flush=True)


def load_board_ts() -> Optional[str]:
    try:
        with open(BOARD_TS_FILE, "r") as f:
            return f.read().strip()
    except Exception:
        return None


def board_line_for_spot(spot: SpotRecord) -> str:
    if spot.state == "open":
        status = "🟢 Open"
    elif spot.state == "held_user":
        name = DISPLAY_NAMES.get(spot.held_for_user_id, f"<@{spot.held_for_user_id}>")
        status = f"🟡 Held for {name}"
    elif spot.state == "held_group":
        status = f"🟡 {t1_held_message()}" if spot.spot_id == T1 else "🟡 Held"
    elif spot.state == "reserved":
        name = display_name_for_user(spot.reserved_for_user_id)
        status = f"🔴 Booked by {name}"
    else:
        status = spot.state

    label = DISPLAY_SPOT_NAMES.get(spot.spot_id, spot.spot_id)
    return f"{label:<7} {status}"


def build_board_text() -> str:
    lines = ["🚗 *Office Parking Board*\n"]

    for spot in get_all_spots():
        lines.append(board_line_for_spot(spot))

    lines.append(f"\n_Last updated: {local_now().strftime('%-I:%M %p')}_")
    return "\n".join(lines)


def update_parking_board() -> None:
    if not PARKING_CHANNEL_ID:
        print("PARKING_CHANNEL_ID is not set. Board not posted.", flush=True)
        return

    text = build_board_text()
    ts = load_board_ts()

    try:
        if ts:
            slack_app.client.chat_update(
                channel=PARKING_CHANNEL_ID,
                ts=ts,
                text=text,
            )
        else:
            resp = slack_app.client.chat_postMessage(
                channel=PARKING_CHANNEL_ID,
                text=text,
            )
            save_board_ts(resp["ts"])

        print("Parking board updated", flush=True)

    except Exception as e:
        print(f"Board update failed: {e}", flush=True)


# -----------------------------
# Home tab
# -----------------------------
def display_line_for_spot(spot: SpotRecord) -> str:
    label = DISPLAY_SPOT_NAMES.get(spot.spot_id, spot.spot_id)
    return f"{label:<7} {display_status_for_spot(spot)}"


def display_status_for_spot(spot: SpotRecord) -> str:
    if spot.state == "open":
        status = "🟢 Open"

    elif spot.state == "held_user":
        name = DISPLAY_NAMES.get(spot.held_for_user_id, f"<@{spot.held_for_user_id}>")
        status = f"🟡 Held for {name}"

    elif spot.state == "held_group":
        if spot.held_for_group == CINOVA_GROUP_KEY:
            status = f"🟡 {t1_held_message()}"
        else:
            status = "🟡 Held"

    elif spot.state == "reserved":
        name = display_name_for_user(spot.reserved_for_user_id)
        status = f"🔴 Booked by {name}"

    else:
        status = spot.state

    return status


def spot_available_to_user(spot: SpotRecord, user_id: str) -> bool:
    if spot.spot_id == T1:
        return False

    if spot.state == "open":
        return True

    return False


def available_spots_for_user(user_id: str) -> List[SpotRecord]:
    return [
        spot
        for spot in get_all_spots()
        if spot_available_to_user(spot, user_id)
    ]


def has_any_available_spot_for_user(user_id: str) -> bool:
    return len(available_spots_for_user(user_id)) > 0


def away_text_for_user(user_id: str) -> Optional[str]:
    clear_expired_away_dates()
    if user_id == RANDY_ID:
        plan = read_m1()
        today = local_now().date().isoformat()
        lines = []
        if plan.get("end") and plan["end"] >= today:
            value = plan["start"]
            if plan["end"] != value:
                value += " to " + plan["end"]
            lines.append("*Vacation*  ·  " + value)
        dates = sorted({d for d in remote_days(plan) if d >= today})
        if dates:
            lines.append("*Working remotely*  ·  " + ", ".join(dates))
        if not lines:
            return None
        return "*Away dates set*  ·  Synced with Check In\n" + "\n".join(lines)

    with closing(get_db()) as conn:
        row = conn.execute(
            """
            SELECT start_date, end_date
            FROM management_away
            WHERE slack_user_id = ?
            """,
            (user_id,),
        ).fetchone()

    if row is None:
        return None

    return f"Away dates set: {row['start_date']} to {row['end_date']}"


def parking_home_blocks(user_id: str) -> list:
    booked_spot = get_user_booked_spot(user_id)

    if booked_spot:
        label = DISPLAY_SPOT_NAMES.get(booked_spot, booked_spot)
        booking_text = f"You have Spot {label} {booking_day_text()}."
    elif has_any_available_spot_for_user(user_id):
        booking_text = f"You do not have a booking {booking_day_text()}."
    else:
        booking_text = f"Sorry, all spots are reserved for {booking_day_text()}."

    refreshed = local_now().strftime("%-I:%M:%S %p")
    reserve_buttons = [
        {
            "type": "button",
            "text": {"type": "plain_text", "text": DISPLAY_SPOT_NAMES.get(spot.spot_id, spot.spot_id)},
            "action_id": f"reserve_spot_{spot.spot_id}",
            "value": spot.spot_id,
            "style": "primary",
        }
        for spot in available_spots_for_user(user_id)
    ]

    blocks = [
        {
            "type": "header",
            "text": {"type": "plain_text", "text": "Office Parking", "emoji": True},
        },
        {
            "type": "section",
            "text": {"type": "mrkdwn", "text": booking_text},
        },
        {
            "type": "context",
            "elements": [
                {"type": "mrkdwn", "text": f"Last refreshed: {refreshed}"},
            ],
        },
        {"type": "divider"},
    ]

    if user_id in MANAGEMENT_DEFAULTS:
        away_text = away_text_for_user(user_id)

        if away_text:
            remaining = ":calendar: " + away_text
            while len(remaining) > 2900:
                split = remaining.rfind(", ", 0, 2900)
                if split < 0:
                    split = 2898
                blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": remaining[:split]}})
                remaining = remaining[split:].lstrip(", ")
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": remaining}})
            blocks.append({"type": "divider"})

    # Put the status dot first so all dots share the exact same vertical line,
    # independent of Slack's proportional font widths.
    for spot in get_all_spots():
        label = DISPLAY_SPOT_NAMES.get(spot.spot_id, spot.spot_id)
        icon, description = display_status_for_spot(spot).split(" ", 1)
        text = {
            "type": "mrkdwn" if "<@" in description else "plain_text",
            "text": f"{icon}  {label}  {description}",
        }
        if text["type"] == "plain_text":
            text["emoji"] = True
        blocks.append(
            {
                "type": "section",
                "text": text,
            }
        )

    parking_actions = [
        {
            "type": "button",
            "text": {"type": "plain_text", "text": "Release"},
            "action_id": "release_today",
        },
        {
            "type": "button",
            "text": {"type": "plain_text", "text": "Refresh"},
            "action_id": "refresh_home",
        },
    ]

    management_actions = []
    if user_id in MANAGEMENT_DEFAULTS:
        management_actions.extend(
            [
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "Set Away Dates"},
                    "action_id": "open_away_modal",
                },
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "Back / Book My Spot"},
                    "action_id": "clear_away_dates",
                },
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "Manage T1"},
                    "action_id": "manage_t1",
                },
            ]
        )

    blocks.append({"type": "divider"})

    blocks.append(
        {"type": "section", "text": {"type": "mrkdwn", "text": "*Reserve a spot*"}}
    )
    if reserve_buttons:
        # One action block keeps all five stalls on one desktop row. Slack can
        # still adapt the row automatically on narrower mobile screens.
        blocks.append({"type": "actions", "elements": reserve_buttons})
    else:
        blocks.append(
            {"type": "context", "elements": [{"type": "mrkdwn", "text": "No spots available."}]}
        )

    blocks.append(
        {"type": "section", "text": {"type": "mrkdwn", "text": "*Parking controls*"}}
    )
    blocks.append({"type": "actions", "elements": parking_actions})

    if management_actions:
        blocks.append(
            {"type": "section", "text": {"type": "mrkdwn", "text": "*Management*"}}
        )
        blocks.append({"type": "actions", "elements": management_actions})

    return blocks


def publish_home(user_id: str) -> None:
    slack_app.client.views_publish(
        user_id=user_id,
        view={"type": "home", "blocks": parking_home_blocks(user_id)},
    )


def all_known_user_ids() -> List[str]:
    users = {RANDY_ID, KYLIE_ID}

    with closing(get_db()) as conn:
        rows = conn.execute(
            """
            SELECT DISTINCT reserved_for_user_id
            FROM reservations
            WHERE reserved_for_user_id IS NOT NULL
            """
        ).fetchall()

        for r in rows:
            if r["reserved_for_user_id"]:
                users.add(r["reserved_for_user_id"])

    return list(users)


def publish_home_all_users() -> None:
    for user_id in all_known_user_ids():
        try:
            publish_home(user_id)
        except Exception:
            pass


# -----------------------------
# Parking logic
# -----------------------------
def reserve_for_user(user_id: str, requested_spot_id: Optional[str] = None) -> str:
    existing = get_user_booked_spot(user_id)

    if existing:
        label = DISPLAY_SPOT_NAMES.get(existing, existing)
        return f"You already have Spot {label} {booking_day_text()}."

    available = available_spots_for_user(user_id)

    if requested_spot_id:
        if requested_spot_id == "none":
            return "Sorry, no spots are available."

        matching = [s for s in available if s.spot_id == requested_spot_id]

        if not matching:
            label = DISPLAY_SPOT_NAMES.get(requested_spot_id, requested_spot_id)
            return f"Spot {label} is not available to reserve."

        set_spot_state(requested_spot_id, "reserved", reserved_for_user_id=user_id)
        label = DISPLAY_SPOT_NAMES.get(requested_spot_id, requested_spot_id)
        return f"You have Spot {label} {booking_day_text()}."

    if not available:
        return f"Sorry, all spots are reserved for {booking_day_text()}."

    spot = available[0]
    set_spot_state(spot.spot_id, "reserved", reserved_for_user_id=user_id)
    label = DISPLAY_SPOT_NAMES.get(spot.spot_id, spot.spot_id)
    return f"You have Spot {label} {booking_day_text()}."


def release_for_user(user_id: str) -> str:
    booked_spot = get_user_booked_spot(user_id)

    if booked_spot:
        set_spot_state(booked_spot, "open")
        label = DISPLAY_SPOT_NAMES.get(booked_spot, booked_spot)
        return f"Spot {label} is now open."

    return "You do not have a booking to release."


def reset_for_5pm() -> None:
    # Friday evening prepares the weekend. The Sunday reset prepares Monday,
    # and weekday resets prepare the following business day.
    if local_now().weekday() == 4:
        set_spot_state(M1, "open")
        set_spot_state(M2, "open")
        set_spot_state(P1, "open")
        set_spot_state(P2, "open")
        set_spot_state(P3, "open")
        set_spot_state(T1, "held_group", held_for_group=CINOVA_GROUP_KEY)
        return

    if user_is_away(RANDY_ID) or checkin_covers(json.loads(get_app_meta("checkin_m1", "{}")), parking_date()):
        set_spot_state(M1, "open")
    else:
        set_spot_state(M1, "reserved", reserved_for_user_id=RANDY_ID)

    if user_is_away(KYLIE_ID):
        set_spot_state(M2, "open")
    else:
        set_spot_state(M2, "reserved", reserved_for_user_id=KYLIE_ID)

    set_spot_state(P1, "open")
    set_spot_state(P2, "open")
    set_spot_state(P3, "open")
    set_spot_state(T1, "held_group", held_for_group=CINOVA_GROUP_KEY)


# -----------------------------
# Slack handlers
# -----------------------------
@slack_app.event("app_home_opened")
def on_app_home_opened(event, logger):
    publish_home(event["user"])
    logger.info("Published App Home for %s", event["user"])


@slack_app.command("/parking")
def parking_command(ack, body):
    ack()

    user_id = body["user_id"]
    text = body.get("text", "").strip().lower()

    if text == "whoami":
        send_dm(user_id, f"Your Slack user ID is: {user_id}")
        return

    if text in ["reserve", "book"]:
        message = reserve_for_user(user_id)
        publish_home_all_users()
        update_parking_board()
        send_dm(user_id, f":parking: {message}")
        return

    if text in ["release", "cancel"]:
        message = release_for_user(user_id)
        publish_home_all_users()
        update_parking_board()
        send_dm(user_id, f":parking: {message}")
        return

    if text in ["refresh", "status", ""]:
        publish_home(user_id)
        update_parking_board()
        return

    send_dm(
        user_id,
        ":parking: Try `/parking reserve`, `/parking release`, `/parking refresh`, or `/parking whoami`."
    )


@slack_app.action("reserve_today")
def reserve_today_action(ack, body):
    ack()

    user_id = body["user"]["id"]
    message = reserve_for_user(user_id)

    publish_home_all_users()
    update_parking_board()
    send_dm(user_id, f":parking: {message}")


@slack_app.action("reserve_spot_select")
def reserve_spot_select_action(ack, body):
    ack()

    user_id = body["user"]["id"]
    selected_spot = body["actions"][0]["selected_option"]["value"]

    message = reserve_for_user(user_id, selected_spot)

    publish_home_all_users()
    update_parking_board()
    send_dm(user_id, f":parking: {message}")


@slack_app.action(re.compile(r"^reserve_spot_(M1|M2|P1|P2|P3)$"))
def reserve_spot_button_action(ack, body):
    ack()

    user_id = body["user"]["id"]
    selected_spot = body["actions"][0]["value"]
    message = reserve_for_user(user_id, selected_spot)

    publish_home_all_users()
    update_parking_board()
    send_dm(user_id, f":parking: {message}")


@slack_app.action("release_today")
def release_today_action(ack, body):
    ack()

    user_id = body["user"]["id"]
    message = release_for_user(user_id)

    publish_home_all_users()
    update_parking_board()
    send_dm(user_id, f":parking: {message}")


@slack_app.action("open_away_modal")
def open_away_modal_action(ack, body):
    ack()

    user_id = body["user"]["id"]

    if user_id not in MANAGEMENT_DEFAULTS:
        send_dm(user_id, ":parking: Only Randy and Kylie can set away dates.")
        return

    saved = read_m1() if user_id == RANDY_ID else {}
    if not saved.get("end") or saved["end"] < local_now().date().isoformat():
        saved = {}
    slack_app.client.views_open(
        trigger_id=body["trigger_id"],
        view={
            "type": "modal",
            "callback_id": "away_dates_submit",
            "title": {"type": "plain_text", "text": "Away Dates"},
            "submit": {"type": "plain_text", "text": "Save"},
            "close": {"type": "plain_text", "text": "Cancel"},
            "blocks": [
                {
                    "type": "input",
                    "block_id": "start_date_block",
                    "label": {"type": "plain_text", "text": "First day away"},
                    "element": {
                        "type": "datepicker",
                        "action_id": "start_date",
                        **({"initial_date": saved["start"]} if saved else {}),
                    },
                },
                {
                    "type": "input",
                    "block_id": "end_date_block",
                    "label": {"type": "plain_text", "text": "Last day away"},
                    "element": {
                        "type": "datepicker",
                        "action_id": "end_date",
                        **({"initial_date": saved["end"]} if saved else {}),
                    },
                },
            ],
        },
    )


@slack_app.action("clear_away_dates")
def clear_away_dates_action(ack, body):
    ack()

    user_id = body["user"]["id"]

    if user_id not in MANAGEMENT_DEFAULTS:
        send_dm(user_id, ":parking: Only Randy and Kylie can use this button.")
        return

    if user_id == RANDY_ID:
        sync_checkin({"start": None, "end": None}, from_parking=True)
        publish_home_all_users()
        update_parking_board()
        return

    clear_user_away(user_id)

    management_spot = MANAGEMENT_DEFAULTS[user_id]
    set_spot_state(management_spot, "reserved", reserved_for_user_id=user_id)

    label = DISPLAY_SPOT_NAMES.get(management_spot, management_spot)

    send_dm(
        user_id,
        f":parking: Welcome back. Spot {label} is booked for you again."
    )

    publish_home_all_users()
    update_parking_board()


@slack_app.action("refresh_home")
def refresh_home_action(ack, body):
    ack()

    user_id = body["user"]["id"]
    clear_expired_away_dates()
    publish_home(user_id)
    update_parking_board()


@slack_app.action("manage_t1")
def manage_t1_action(ack, body):
    ack()

    user_id = body["user"]["id"]
    if user_id not in MANAGEMENT_DEFAULTS:
        send_dm(user_id, ":parking: Only Randy and Kylie can manage T1.")
        return

    current = get_spot(T1)
    initial_status = "open" if current.state == "open" else "held"

    slack_app.client.views_open(
        trigger_id=body["trigger_id"],
        view={
            "type": "modal",
            "callback_id": "manage_t1_submit",
            "title": {"type": "plain_text", "text": "Manage T1"},
            "submit": {"type": "plain_text", "text": "Save"},
            "close": {"type": "plain_text", "text": "Cancel"},
            "blocks": [
                {
                    "type": "input",
                    "block_id": "t1_status_block",
                    "label": {"type": "plain_text", "text": "T1 status"},
                    "element": {
                        "type": "radio_buttons",
                        "action_id": "t1_status",
                        "initial_option": {
                            "text": {"type": "plain_text", "text": "Open" if initial_status == "open" else "Held"},
                            "value": initial_status,
                        },
                        "options": [
                            {"text": {"type": "plain_text", "text": "Held"}, "value": "held"},
                            {"text": {"type": "plain_text", "text": "Open"}, "value": "open"},
                        ],
                    },
                },
                {
                    "type": "input",
                    "block_id": "t1_message_block",
                    "optional": True,
                    "label": {"type": "plain_text", "text": "Held message"},
                    "element": {
                        "type": "plain_text_input",
                        "action_id": "t1_message",
                        "initial_value": t1_held_message(),
                        "max_length": 150,
                    },
                },
            ],
        },
    )


@slack_app.view("manage_t1_submit")
def manage_t1_submit_view(ack, body, view):
    user_id = body["user"]["id"]
    if user_id not in MANAGEMENT_DEFAULTS:
        ack()
        return

    values = view["state"]["values"]
    status = values["t1_status_block"]["t1_status"]["selected_option"]["value"]
    message = values["t1_message_block"]["t1_message"].get("value") or ""

    if status == "held" and not message.strip():
        ack(
            {
                "response_action": "errors",
                "errors": {"t1_message_block": "Enter the message to display for T1."},
            }
        )
        return

    ack()
    set_t1_control(status, message)
    publish_home_all_users()
    update_parking_board()
    send_dm(user_id, f":parking: T1 is now {status}.")


@slack_app.view("away_dates_submit")
def away_dates_submit_view(ack, body, view):
    user_id = body["user"]["id"]

    if user_id not in MANAGEMENT_DEFAULTS:
        ack()
        return
    values = view["state"]["values"]
    start_date = values["start_date_block"]["start_date"]["selected_date"]
    end_date = values["end_date_block"]["end_date"]["selected_date"]

    if start_date > end_date:
        ack(
            {
                "response_action": "errors",
                "errors": {
                    "end_date_block": "End date must be after the start date."
                },
            }
        )
        return

    if user_id == RANDY_ID and end_date < local_now().date().isoformat():
        ack({"response_action": "errors", "errors": {"end_date_block": "Choose today or later."}})
        return
    ack()

    if user_id == RANDY_ID:
        sync_checkin({"start": start_date, "end": end_date}, from_parking=True)
        publish_home_all_users()
        update_parking_board()
        return

    set_user_away(user_id, start_date, end_date)

    management_spot = MANAGEMENT_DEFAULTS[user_id]

    if user_is_away(user_id):
        current_spot = get_spot(management_spot)

        if current_spot.state == "reserved" and current_spot.reserved_for_user_id != user_id:
            pass
        else:
            set_spot_state(management_spot, "open")

    label = DISPLAY_SPOT_NAMES.get(management_spot, management_spot)

    send_dm(
        user_id,
        f":parking: Spot {label} will be open from {start_date} to {end_date}."
    )

    publish_home_all_users()
    update_parking_board()


# -----------------------------
# Scheduler
# -----------------------------
def scheduled_5pm_reset() -> None:
    clear_expired_away_dates()
    reset_for_5pm()
    publish_home_all_users()
    update_parking_board()
    print("Parking reset completed at 5:00 PM local time", flush=True)


# -----------------------------
# App lifecycle
# -----------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    global scheduler

    db_dir = os.path.dirname(DATABASE_PATH)

    if db_dir:
        os.makedirs(db_dir, exist_ok=True)

    init_db()
    apply_v2_weekend_migration()
    clear_expired_away_dates()
    publish_home_all_users()
    update_parking_board()

    scheduler = BackgroundScheduler(timezone=PARKING_TIMEZONE)
    scheduler.add_job(
        scheduled_5pm_reset,
        "cron",
        day_of_week=RESET_CRON_DAYS,
        hour=17,
        minute=0,
    )
    scheduler.start()
    print("Scheduler started", flush=True)

    yield

    if scheduler:
        scheduler.shutdown()

    print("Scheduler stopped", flush=True)


api = FastAPI(title="Parking Bot", lifespan=lifespan)


# -----------------------------
# Routes
# -----------------------------
def remote_days(plan: dict) -> list:
    if "remote_dates" in plan:
        return plan["remote_dates"]
    return [plan["remote"]] if plan.get("remote") else []


def checkin_covers(plan: dict, day: str) -> bool:
    return day in remote_days(plan) or bool(
        plan.get("start") and plan["start"] <= day <= plan["end"]
    )


def m1_record(conn):
    row = conn.execute("SELECT value FROM app_meta WHERE key='checkin_m1'").fetchone()
    current = json.loads(row["value"]) if row else {}
    # Before two-way sync, Parking stored its own dates in management_away.
    if "vacation_version" not in current:
        old = conn.execute(
            "SELECT start_date,end_date FROM management_away WHERE slack_user_id=? AND end_date>=?",
            (RANDY_ID, local_now().date().isoformat()),
        ).fetchone()
        if old:
            current.update(start=old["start_date"], end=old["end_date"])
        current["vacation_version"] = current.get("version", 0)
    return current


def read_m1():
    with closing(get_db()) as conn:
        return m1_record(conn)


def sync_checkin(plan: dict, from_parking=False) -> dict:
    with closing(get_db()) as conn:
        conn.execute("BEGIN IMMEDIATE")
        day = parking_date()
        previous = m1_record(conn)
        if from_parking:
            plan = dict(plan, remote=previous.get("remote"), remote_dates=remote_days(previous),
                        version=max(time.time_ns() // 1_000_000, previous.get("version", 0) + 1))
        elif previous.get("version", 0) >= plan["version"]:
            return {"ok": True, "changed": False, "current": previous}
        if plan.pop("remote_only", False):
            plan.update(start=previous.get("start"), end=previous.get("end"),
                        vacation_version=previous.get("vacation_version", 0))
        else:
            plan["vacation_version"] = plan["version"]
        if plan.get("start"):
            conn.execute(
                """INSERT INTO management_away(slack_user_id,start_date,end_date) VALUES(?,?,?)
                   ON CONFLICT(slack_user_id) DO UPDATE SET start_date=excluded.start_date,
                   end_date=excluded.end_date""", (RANDY_ID, plan["start"], plan["end"]))
        else:
            conn.execute("DELETE FROM management_away WHERE slack_user_id=?", (RANDY_ID,))
        changed = False
        now = local_now()
        if checkin_covers(plan, day):
            changed = conn.execute(
                """UPDATE reservations SET state='open', reserved_for_user_id=NULL, updated_at=?
                   WHERE spot_id=? AND state='reserved' AND reserved_for_user_id=?
                   AND held_for_user_id IS NULL AND held_for_group IS NULL""",
                (now.isoformat(), M1, RANDY_ID),
            ).rowcount > 0
        elif checkin_covers(previous, day) and (
            now.weekday() < 4 or (now.weekday() == 4 and now.hour < 17)
            or (now.weekday() == 6 and now.hour >= 17)
        ):
            changed = conn.execute(
                """UPDATE reservations SET state='reserved', reserved_for_user_id=?, updated_at=?
                   WHERE spot_id=? AND state='open' AND reserved_for_user_id IS NULL
                   AND held_for_user_id IS NULL AND held_for_group IS NULL""",
                (RANDY_ID, now.isoformat(), M1),
            ).rowcount > 0
        conn.execute(
            """INSERT INTO app_meta(key,value) VALUES('checkin_m1',?)
               ON CONFLICT(key) DO UPDATE SET value=excluded.value""",
            (json.dumps(plan),),
        )
        spot = conn.execute("SELECT state FROM reservations WHERE spot_id=?", (M1,)).fetchone()
        conn.commit()
    return {"ok": True, "changed": changed, "current": plan, "day": day, "state": spot["state"]}


@api.post("/check-in/m1")
def checkin_m1(plan: dict, req: Request, background: BackgroundTasks):
    secret = os.environ.get("CHECKIN_PARKING_KEY")
    if not secret or not hmac.compare_digest(req.headers.get("authorization", "").encode(), ("Bearer " + secret).encode()):
        raise HTTPException(status_code=403)
    if plan == {"read": True}:
        return {"ok": True, "current": read_m1()}
    if plan == {"probe": True}:
        return {"ok": True}
    try:
        if type(plan.get("remote_only", False)) is not bool:
            raise ValueError()
        if set(plan) - {"remote_only", "remote_dates"} != {"remote", "start", "end", "version"} or type(plan["version"]) is not int:
            raise ValueError()
        if "remote_dates" in plan:
            days = plan["remote_dates"]
            if not isinstance(days, list) or any(not isinstance(d, str) or date.fromisoformat(d).isoformat() != d for d in days):
                raise ValueError()
            plan["remote_dates"] = sorted(set(days))
        for key in ("remote", "start", "end"):
            if plan[key] is not None and date.fromisoformat(plan[key]).isoformat() != plan[key]:
                raise ValueError()
        if bool(plan["start"]) != bool(plan["end"]) or (plan["start"] and plan["start"] > plan["end"]):
            raise ValueError()
    except (TypeError, ValueError):
        raise HTTPException(status_code=400)
    result = sync_checkin(plan)
    if result.get("changed"):
        background.add_task(update_parking_board)
        background.add_task(publish_home_all_users)
    else:
        background.add_task(publish_home, RANDY_ID)
    return result


@api.get("/")
def root():
    return {"status": "Parking bot is running"}


@api.get("/health")
def health():
    return {"ok": True, "time": local_now().isoformat()}


@api.post("/slack/events")
async def slack_events(req: Request):
    body = await req.body()

    try:
        payload = json.loads(body.decode("utf-8"))
    except Exception:
        return PlainTextResponse("Invalid request", status_code=400)

    if payload.get("type") == "url_verification":
        return PlainTextResponse(payload["challenge"], status_code=200)

    return await handler.handle(req)


@api.post("/slack/interactivity")
async def slack_interactivity(req: Request):
    return await handler.handle(req)


@api.post("/slack/commands")
async def slack_commands(req: Request):
    return await handler.handle(req)
