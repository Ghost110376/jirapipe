#!/usr/bin/env python3
"""Internal Oak Labs LLC Ed25519 keypair and offline license generator for JiraPipe."""

from __future__ import annotations

import argparse
import base64
import json
import os
import stat
from datetime import datetime, timedelta, timezone
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def init_keys(private_out: Path) -> str:
    """Generate an Ed25519 keypair, save the private PEM securely, and return base64url public key."""
    private_key = Ed25519PrivateKey.generate()
    private_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    private_out.parent.mkdir(parents=True, exist_ok=True)
    private_out.write_bytes(private_pem)
    os.chmod(private_out, stat.S_IRUSR | stat.S_IWUSR)

    pub_raw = private_key.public_key().public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )
    return _b64url_encode(pub_raw)


def sign_license(
    private_key_path: Path,
    tier: str,
    org: str,
    days: int,
    site: str | None = None,
) -> str:
    """Sign an offline JP1.<payload>.<signature> license key."""
    tier_norm = tier.strip().lower()
    if tier_norm not in {"starter", "team", "scale"}:
        raise ValueError(f"Unsupported tier '{tier}'. Expected starter, team, or scale.")

    private_key = serialization.load_pem_private_key(private_key_path.read_bytes(), password=None)
    if not isinstance(private_key, Ed25519PrivateKey):
        raise ValueError("Private key is not an Ed25519 key.")

    now = datetime.now(timezone.utc).replace(microsecond=0)
    expires = now + timedelta(days=days)
    payload: dict[str, str] = {
        "v": "1",
        "tier": tier_norm,
        "org": org.strip(),
        "issued_at": now.isoformat(),
        "expires_at": expires.isoformat(),
    }
    if site:
        payload["site"] = site.strip().lower()

    payload_bytes = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    payload_b64 = _b64url_encode(payload_bytes)
    signature = private_key.sign(payload_b64.encode("ascii"))
    return f"JP1.{payload_b64}.{_b64url_encode(signature)}"


def main() -> None:
    parser = argparse.ArgumentParser(description="Oak Labs JiraPipe Ed25519 license keygen")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init-keys", help="Generate Ed25519 signing keypair")
    p_init.add_argument("--private-out", required=True, type=Path, help="Output PEM file path")

    p_sign = sub.add_parser("sign", help="Sign an offline JP1 license key")
    p_sign.add_argument("--private-key", required=True, type=Path, help="Path to Ed25519 PEM")
    p_sign.add_argument("--tier", required=True, choices=["starter", "team", "scale"])
    p_sign.add_argument("--org", required=True, help="Customer organization name")
    p_sign.add_argument("--days", type=int, default=365, help="Validity duration in days")
    p_sign.add_argument("--site", default=None, help="Optional Jira Cloud site domain constraint")

    args = parser.parse_args()
    if args.command == "init-keys":
        pub_b64 = init_keys(args.private_out)
        print(f"PRIVATE_KEY_SAVED={args.private_out}")
        print(f"PUBLIC_KEY_B64={pub_b64}")
    elif args.command == "sign":
        token = sign_license(args.private_key, args.tier, args.org, args.days, args.site)
        print(token)


if __name__ == "__main__":
    main()
