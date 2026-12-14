import json
from datetime import datetime, timezone

from jirapipe.transform import reconstruct_field_history, transform_issue_batch


def test_reconstruct_field_history_synthesizes_initial_state():
    issue = {
        "id": "100",
        "key": "ENG-100",
        "fields": {
            "created": "2026-12-01T10:00:00.000+0000",
            "creator": {"accountId": "u1", "displayName": "Creator"},
            "status": {"id": "3", "name": "Done"},
            "priority": {"id": "2", "name": "High"},
            "issuetype": {"id": "10004", "name": "Story"},
        },
    }
    histories = [
        {
            "id": "20",
            "created": "2026-12-03T12:00:00.000+0000",
            "author": {"accountId": "u2", "displayName": "Editor"},
            "items": [{"field": "status", "fieldId": "status", "from": "2", "fromString": "In Progress", "to": "3", "toString": "Done"}],
        },
        {
            "id": "10",
            "created": "2026-12-02T09:00:00.000+0000",
            "author": {"accountId": "u2", "displayName": "Editor"},
            "items": [{"field": "status", "fieldId": "status", "from": "1", "fromString": "To Do", "to": "2", "toString": "In Progress"}],
        },
    ]

    rows = reconstruct_field_history(issue, histories, synced_at=datetime(2026, 12, 10, tzinfo=timezone.utc))
    by_id = {r["history_id"]: r for r in rows}

    # Initial status reconstructed from earliest transition (id=10 -> fromString='To Do')
    init_status = by_id["ENG-100:created:status"]
    assert init_status["is_initial_state"] is True
    assert init_status["to_string"] == "To Do"
    assert init_status["changed_at"] == datetime(2026, 12, 1, 10, 0, tzinfo=timezone.utc)

    # Unmodified core fields snapshot current value as initial state
    assert by_id["ENG-100:created:priority"]["to_string"] == "High"
    assert by_id["ENG-100:created:issuetype"]["to_string"] == "Story"

    # Real transitions preserved in chronological order
    real = [r for r in rows if not r["is_initial_state"]]
    assert [(r["from_string"], r["to_string"]) for r in real] == [
        ("To Do", "In Progress"),
        ("In Progress", "Done"),
    ]


def test_transform_issue_batch_handles_customfields_sprints_worklogs_and_slas():
    fields_meta = [
        {
            "id": "customfield_10020",
            "name": "Sprint",
            "custom": True,
            "schema": {"type": "array", "custom": "com.pyxis.greenhopper.jira:gh-sprint"},
        },
        {
            "id": "customfield_10050",
            "name": "Story Points",
            "custom": True,
            "schema": {"type": "number"},
        },
        {
            "id": "customfield_10051",
            "name": "Customer Tier",
            "custom": True,
            "schema": {"type": "option"},
        },
    ]
    entry = {
        "issue": {
            "id": "201",
            "key": "SUP-5",
            "fields": {
                "created": "2026-12-10T10:00:00.000+0000",
                "updated": "2026-12-11T15:30:00.000-0500",
                "project": {"key": "SUP", "name": "Support"},
                "issuetype": {"id": "10004", "name": "Story", "subtask": False},
                "status": {"id": "1", "name": "Open", "statusCategory": {"name": "To Do"}},
                "summary": "Customer issue",
                "description": {"type": "doc", "version": 1, "content": [{"type": "paragraph", "content": [{"type": "text", "text": "Hello"}]}]},
                "labels": ["vip"],
                "customfield_10020": [
                    {"id": 99, "name": "Sprint 99", "state": "active", "boardId": 5, "startDate": "2026-12-01T00:00:00Z"}
                ],
                "customfield_10050": 5,
                "customfield_10051": {"id": "10", "value": "Enterprise"},
            },
        },
        "histories": [],
        "worklogs": [{"id": "77", "timeSpentSeconds": 1800, "started": "2026-12-11T11:00:00Z"}],
        "slas": [
            {
                "id": "1",
                "name": "Time to first response",
                "completedCycles": [{"breached": False, "paused": False, "elapsedTime": {"millis": 60000}, "goalDuration": {"millis": 3600000}}],
            }
        ],
    }

    batch = transform_issue_batch([entry], fields_meta)
    assert len(batch.issues) == 1
    row = batch.issues[0]
    assert row["issue_key"] == "SUP-5"
    assert row["description_text"] == "Hello"
    assert row["sprint_id"] == "99"
    assert row["customfield_10050"] == 5.0
    assert row["customfield_10051"] == "Enterprise"
    assert batch.customfield_types["customfield_10050"] == "DOUBLE PRECISION"
    assert batch.customfield_types["customfield_10051"] == "TEXT"
    assert json.loads(row["custom_fields_json"])["customfield_10051"] == "Enterprise"
    assert len(batch.sprints) == 1
    assert len(batch.worklogs) == 1
    assert len(batch.jsm_sla_cycles) == 1
    assert batch.custom_fields[0]["field_id"] == "customfield_10020"
