from datetime import datetime, timedelta, timezone

import pytest

from jirapipe.license import LicenseError, verify_license_key
from scripts.keygen import init_keys, sign_license


def test_free_tier_when_no_key():
    ent = verify_license_key(None)
    assert ent.tier == "free"
    assert ent.max_issues == 1500
    assert ent.audit is True
    assert ent.changelog_history is True
    assert ent.customfield_ddl is True
    assert ent.jsm_slas is True
    assert "bigquery" in ent.allowed_destinations
    assert "snowflake" in ent.allowed_destinations


def test_valid_signed_keys_for_starter_team_scale(tmp_path):
    priv = tmp_path / "test_ed25519.pem"
    pub = init_keys(priv)

    starter_key = sign_license(priv, tier="starter", org="Acme Corp", days=30)
    ent_s = verify_license_key(starter_key, public_key_b64=pub)
    assert ent_s.tier == "starter"
    assert ent_s.max_issues == 25_000
    assert ent_s.changelog_history is True
    assert ent_s.customfield_ddl is True
    assert ent_s.jsm_slas is True
    assert ent_s.allowed_destinations == ("parquet", "s3", "postgres")
    assert ent_s.days_until_expiry is not None and ent_s.days_until_expiry >= 29

    team_key = sign_license(priv, tier="team", org="Beta LLC", days=30, site="beta.atlassian.net")
    ent_t = verify_license_key(team_key, public_key_b64=pub, site_url="https://beta.atlassian.net")
    assert ent_t.tier == "team"
    assert ent_t.max_issues == 250_000
    assert ent_t.changelog_history is True
    assert ent_t.customfield_ddl is True
    assert ent_t.jsm_slas is True

    scale_key = sign_license(priv, tier="scale", org="Mega Inc", days=365)
    ent_sc = verify_license_key(scale_key, public_key_b64=pub)
    assert ent_sc.tier == "scale"
    assert ent_sc.max_issues is None
    assert ent_sc.jsm_slas is True


def test_tampered_and_expired_keys_rejected(tmp_path):
    priv = tmp_path / "test_ed25519.pem"
    pub = init_keys(priv)

    team_key = sign_license(priv, tier="team", org="Acme", days=10)
    prefix, payload_b64, sig_b64 = team_key.split(".")
    flipped = ("A" if payload_b64[0] != "A" else "B") + payload_b64[1:]
    tampered = f"{prefix}.{flipped}.{sig_b64}"

    with pytest.raises(LicenseError, match="signature verification failed"):
        verify_license_key(tampered, public_key_b64=pub)

    with pytest.raises(LicenseError, match="expired"):
        verify_license_key(
            team_key,
            public_key_b64=pub,
            now=datetime.now(timezone.utc) + timedelta(days=30),
        )

    site_bound = sign_license(priv, tier="team", org="Acme", days=10, site="allowed.atlassian.net")
    with pytest.raises(LicenseError, match="scoped to site"):
        verify_license_key(site_bound, public_key_b64=pub, site_url="https://other.atlassian.net")
