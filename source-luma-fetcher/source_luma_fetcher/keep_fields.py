"""Keep only the listed fields before a Luma record is stored. The email or user id is hashed into guest_key first."""

import hashlib
from typing import Any, Mapping, Optional, Tuple

GUEST_RECORD_FIELDS = ("api_id", "event_api_id")

GUEST_FIELDS = (
    "api_id",
    "id",
    "approval_status",
    "created_at",
    "invited_at",
    "joined_at",
    "registered_at",
    "checked_in_at",
)

TICKET_FIELDS = (
    "id",
    "api_id",
    "name",
    "amount",
    "amount_tax",
    "amount_discount",
    "currency",
    "is_captured",
    "checked_in_at",
    "event_ticket_type_id",
)

EVENT_RECORD_FIELDS = ("api_id",)

EVENT_FIELDS = (
    "api_id",
    "id",
    "user_id",
    "calendar_id",
    "name",
    "description",
    "description_md",
    "url",
    "cover_url",
    "timezone",
    "status",
    "visibility",
    "event_type",
    "category",
    "start_at",
    "end_at",
    "created_at",
    "updated_at",
    "duration_interval",
    "duration_minutes",
    "guest_count",
    "max_capacity",
    "min_capacity",
    "published",
    "cancelled",
    "ticketed",
    "recurring",
    "like_count",
    "share_count",
    "comment_count",
)

HOST_FIELDS = ("id", "api_id")

ADDRESS_FIELDS = (
    "address",
    "city",
    "region",
    "country",
    "city_state",
    "full_address",
    "description",
    "google_maps_place_id",
    "apple_maps_place_id",
)

REGISTRATION_FIELDS = ("type", "guest_limit", "opens_at", "closes_at")

PRICING_FIELDS = ("base_price", "currency", "has_free_tickets", "has_paid_tickets")

TAG_FIELDS = ("id", "name")

QUESTION_FIELDS = ("id", "label", "required", "question_type", "options")


def sha512_identifier(value: Any, kind: str) -> Optional[str]:
    """SHA-512 hex digest of ``kind:value``, after trimming and lowercasing."""
    if value is None:
        return None
    normalized = str(value).strip().lower()
    if not normalized:
        return None
    return hashlib.sha512(f"{kind}:{normalized}".encode()).hexdigest()


def _first_present(*values: Any) -> Any:
    for value in values:
        if value is not None and str(value).strip():
            return value
    return None


def guest_key(guest: Any) -> Optional[str]:
    """Same person, same key. Email wins over the Luma user id."""
    if not isinstance(guest, dict):
        return None
    email = _first_present(guest.get("email"), guest.get("user_email"))
    if email is not None:
        return sha512_identifier(email, "email")
    user_id = _first_present(guest.get("user_id"), guest.get("user_api_id"))
    if user_id is not None:
        return sha512_identifier(user_id, "user")
    return None


def _pick(record: Any, fields: Tuple[str, ...]) -> Any:
    if not isinstance(record, dict):
        return record
    return {field: record[field] for field in fields if field in record}


def _pick_each(items: Any, fields: Tuple[str, ...]) -> Any:
    if not isinstance(items, list):
        return items
    return [_pick(item, fields) if isinstance(item, dict) else item for item in items]


def _guest_object(guest: Any) -> Any:
    if not isinstance(guest, dict):
        return guest
    key = guest_key(guest)
    cleaned = _pick(guest, GUEST_FIELDS)
    if "event_ticket" in guest:
        cleaned["event_ticket"] = _pick(guest["event_ticket"], TICKET_FIELDS)
    if "event_tickets" in guest:
        cleaned["event_tickets"] = _pick_each(guest["event_tickets"], TICKET_FIELDS)
    if key is not None:
        cleaned["guest_key"] = key
    return cleaned


def keep_guest_record(record: Mapping[str, Any]) -> Mapping[str, Any]:
    if not isinstance(record, dict):
        return record
    cleaned = _pick(record, GUEST_RECORD_FIELDS)
    if "guest" in record:
        cleaned["guest"] = _guest_object(record["guest"])
    key = guest_key(record)
    if key is not None:
        cleaned["guest_key"] = key
    return cleaned


def _event_object(event: Any) -> Any:
    if not isinstance(event, dict):
        return event
    cleaned = _pick(event, EVENT_FIELDS)
    if "geo_address_json" in event:
        cleaned["geo_address_json"] = _pick(event["geo_address_json"], ADDRESS_FIELDS)
    if "host" in event:
        cleaned["host"] = _pick(event["host"], HOST_FIELDS)
    if "registration" in event:
        cleaned["registration"] = _pick(event["registration"], REGISTRATION_FIELDS)
    if "pricing" in event:
        cleaned["pricing"] = _pick(event["pricing"], PRICING_FIELDS)
    if "registration_questions" in event:
        cleaned["registration_questions"] = _pick_each(event["registration_questions"], QUESTION_FIELDS)
    return cleaned


def keep_event_record(record: Mapping[str, Any]) -> Mapping[str, Any]:
    if not isinstance(record, dict):
        return record
    cleaned = _pick(record, EVENT_RECORD_FIELDS)
    if "event" in record:
        cleaned["event"] = _event_object(record["event"])
    if "tags" in record:
        cleaned["tags"] = _pick_each(record["tags"], TAG_FIELDS)
    return cleaned
