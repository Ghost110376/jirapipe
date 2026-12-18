"""Zero-network offline Ed25519 license verification for JiraPipe."""

from __future__ import annotations

import base64
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from urllib.parse import urlparse

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

DEFAULT_PUBLIC_KEY_B64 = "ydyNCF2o6VMcxg3bX1bh_9gq8g-5ka9hiwoUfP5NMIg"


class LicenseError(ValueError):
    """Raised when a supplied JiraPipe license key is malformed, invalid, or expired."""


@dataclass(frozen=True)
class LicenseEntitlements:
    tier: str
    org: str
    max_issues: int | None
    audit: bool
    changelog_history: bool
    customfield_ddl: bool
    jsm_slas: bool
    expires_at: str | None = None
    site: str | None = None
    allowed_destinations: tuple[str, ...] = ("parquet", "s3", "postgres", "bigquery", "snowflake")
    days_until_expiry: int | None = None


ALL_DESTINATIONS: tuple[str, ...] = ("parquet", "s3", "postgres", "bigquery", "snowflake")
STARTER_DESTINATIONS: tuple[str, ...] = ("parquet", "s3", "postgres")


TIER_MATRIX: dict[str, dict[str, object]] = {
    "free": {
        "max_issues": 1500,
        "audit": True,
        "changelog_history": True,
        "customfield_ddl": True,
        "jsm_slas": True,
        "allowed_destinations": ALL_DESTINATIONS,
    },
    "starter": {
        "max_issues": 25_000,
        "audit": True,
        "changelog_history": True,
        "customfield_ddl": True,
        "jsm_slas": True,
        "allowed_destinations": STARTER_DESTINATIONS,
    },
    "team": {
        "max_issues": 250_000,
        "audit": True,
        "changelog_history": True,
        "customfield_ddl": True,
        "jsm_slas": True,
        "allowed_destinations": ALL_DESTINATIONS,
    },
    "scale": {
        "max_issues": None,
        "audit": True,
        "changelog_history": True,
        "customfield_ddl": True,
        "jsm_slas": True,
        "allowed_destinations": ALL_DESTINATIONS,
    },
}


def _b64url_decode(segment: str) -> bytes:
    padding = "=" * (-len(segment) % 4)
    try:
        return base64.urlsafe_b64decode(segment + padding)
    except Exception as exc:
        raise LicenseError("Invalid base64url encoding in license key.") from exc


def _extract_host(site_url: str | None) -> str:
    if not site_url:
        return ""
    parsed = urlparse(site_url if "://" in site_url else f"https://{site_url}")
    return (parsed.hostname or "").lower()


def verify_license_key(
    license_key: str | None,
    public_key_b64: str = DEFAULT_PUBLIC_KEY_B64,
    now: datetime | None = None,
    site_url: str | None = None,
) -> LicenseEntitlements:
    """Verify an offline JP1.<payload>.<sig> Ed25519 license key or return free-tier limits."""
    if not license_key or not license_key.strip():
        free_cfg = TIER_MATRIX["free"]
        return LicenseEntitlements(
            tier="free",
            org="Free / Community",
            max_issues=free_cfg["max_issues"],  # type: ignore[arg-type]
            audit=True,
            changelog_history=True,
            customfield_ddl=True,
            jsm_slas=True,
            allowed_destinations=ALL_DESTINATIONS,
            days_until_expiry=None,
        )

    parts = license_key.strip().split(".")
    if len(parts) != 3 or parts[0] != "JP1":
        raise LicenseError("Invalid license key format. Expected JP1.<payload>.<signature>.")

    _, payload_b64, sig_b64 = parts
    pub_raw = _b64url_decode(public_key_b64)
    if len(pub_raw) != 32:
        raise LicenseError("Invalid Ed25519 public key length.")
    public_key = Ed25519PublicKey.from_public_bytes(pub_raw)

    signature = _b64url_decode(sig_b64)
    try:
        public_key.verify(signature, payload_b64.encode("ascii"))
    except InvalidSignature as exc:
        raise LicenseError("License signature verification failed.") from exc

    try:
        payload = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
    except Exception as exc:
        raise LicenseError("License payload is not valid UTF-8 JSON.") from exc

    tier = str(payload.get("tier") or "").lower()
    if tier not in {"starter", "team", "scale"}:
        raise LicenseError(f"Unsupported license tier '{tier}'.")

    expires_raw = payload.get("expires_at")
    if not expires_raw:
        raise LicenseError("License payload is missing expires_at.")
    try:
        expires_dt = datetime.fromisoformat(str(expires_raw).replace("Z", "+00:00"))
        if expires_dt.tzinfo is None:
            expires_dt = expires_dt.replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise LicenseError(f"Invalid expires_at timestamp '{expires_raw}'.") from exc

    check_now = now or datetime.now(timezone.utc)
    if check_now > expires_dt:
        raise LicenseError(f"License key expired on {expires_dt.isoformat()}.")

    licensed_site = str(payload.get("site") or "").strip().lower() or None
    if licensed_site and site_url:
        actual_host = _extract_host(site_url)
        if actual_host and actual_host != licensed_site:
            raise LicenseError(
                f"License key is scoped to site '{licensed_site}', not '{actual_host}'."
            )

    cfg = TIER_MATRIX[tier]
    days_left = max(0, int((expires_dt - check_now).total_seconds() // 86400))
    return LicenseEntitlements(
        tier=tier,
        org=str(payload.get("org") or "Licensed Organization"),
        max_issues=cfg["max_issues"],  # type: ignore[arg-type]
        audit=bool(cfg["audit"]),
        changelog_history=bool(cfg["changelog_history"]),
        customfield_ddl=bool(cfg["customfield_ddl"]),
        jsm_slas=bool(cfg["jsm_slas"]),
        expires_at=expires_dt.isoformat(),
        site=licensed_site,
        allowed_destinations=cfg["allowed_destinations"],  # type: ignore[arg-type]
        days_until_expiry=days_left,
    )
