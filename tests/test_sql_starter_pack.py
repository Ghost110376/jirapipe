from pathlib import Path


ROOT = Path(__file__).resolve().parent.parent


def test_sql_starter_pack_queries_present_and_safe():
    expected = [
        "time_in_status.sql",
        "cycle_and_lead_time.sql",
        "sprint_velocity_carryover.sql",
        "jsm_sla_compliance.sql",
    ]
    sql_dir = ROOT / "sql"
    for name in expected:
        p = sql_dir / name
        assert p.exists(), f"missing {p}"
        text = p.read_text(encoding="utf-8")
        assert "SELECT" in text.upper()
        assert "DROP " not in text.upper()
        assert "DELETE " not in text.upper()
    assert "is_initial_state" in (sql_dir / "time_in_status.sql").read_text(encoding="utf-8")
    assert "LEAD(" in (sql_dir / "time_in_status.sql").read_text(encoding="utf-8")


def test_github_marketplace_action_yml_valid_structure():
    action_path = ROOT / "action.yml"
    assert action_path.exists()
    content = action_path.read_text(encoding="utf-8")
    assert "branding:" in content
    assert 'using: "composite"' in content
    assert "ghcr.io/theoaklabs/jirapipe:v1" in content
    assert "--log-http-hosts" in content
    desc_line = next(line for line in content.splitlines() if line.startswith("description:"))
    desc = desc_line.split(":", 1)[1].strip().strip('"').strip("'")
    assert 0 < len(desc) < 125
