"""Normalize Jira Cloud v3 issues, changelogs, sprints, worklogs, custom fields, and JSM SLAs."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from typing import Any

CUSTOMFIELD_COL_RE = re.compile(r"^customfield_[0-9]+$")
CORE_TRACKED_FIELDS = ("status", "priority", "assignee", "issuetype")


def parse_jira_timestamp(raw: str | None) -> datetime | None:
    """Parse ISO-8601 Jira timestamps (including -0500 / +0000 / Z) into UTC datetime."""
    if not raw:
        return None
    s = raw.strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def extract_adf_text(node: Any) -> str | None:
    """Flatten Atlassian Document Format (ADF) or plain text into clean readable text."""
    if node is None:
        return None
    if isinstance(node, str):
        return node
    if not isinstance(node, dict):
        return str(node)

    parts: list[str] = []

    def walk(cur: Any) -> None:
        if isinstance(cur, dict):
            ntype = cur.get("type")
            if ntype == "text" and "text" in cur:
                parts.append(str(cur["text"]))
            elif ntype == "hardBreak":
                parts.append("\n")
            for child in cur.get("content") or []:
                walk(child)
            if ntype in {"paragraph", "heading", "listItem"}:
                parts.append("\n")
        elif isinstance(cur, list):
            for item in cur:
                walk(item)

    walk(node)
    text = "".join(parts).strip()
    return text or None


def find_sprint_field_id(fields_meta: list[dict[str, Any]]) -> str:
    """Find the active Jira Software sprint custom field id from /rest/api/3/field metadata."""
    for meta in fields_meta:
        schema = meta.get("schema") or {}
        if schema.get("custom") == "com.pyxis.greenhopper.jira:gh-sprint":
            fid = str(meta.get("id") or "")
            if fid:
                return fid
    return "customfield_10020"


def extract_custom_fields_catalog(
    fields_meta: list[dict[str, Any]],
    synced_at: datetime,
) -> list[dict[str, Any]]:
    """Build normalized rows for the `custom_fields` catalog table."""
    rows: list[dict[str, Any]] = []
    for meta in fields_meta:
        field_id = str(meta.get("id") or "")
        if not field_id:
            continue
        is_custom = bool(meta.get("custom")) or field_id.startswith("customfield_")
        if not is_custom:
            continue
        schema = meta.get("schema") or {}
        rows.append(
            {
                "field_id": field_id,
                "name": str(meta.get("name") or field_id),
                "schema_type": str(schema.get("type") or "string"),
                "schema_custom": str(schema.get("custom") or "") or None,
                "is_array": schema.get("type") == "array",
                "synced_at": synced_at,
            }
        )
    return rows


def normalize_customfield_value(value: Any) -> Any:
    """Normalize arbitrary Jira customfield_* values into scalar primitives or JSON strings."""
    if value is None:
        return None
    if isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, dict):
        if value.get("type") == "doc" and "content" in value:
            return extract_adf_text(value)
        for key in ("value", "name", "displayName", "key", "id"):
            if key in value and value[key] is not None and not isinstance(value[key], (dict, list)):
                return str(value[key])
        return json.dumps(value, separators=(",", ":"), sort_keys=True)
    if isinstance(value, list):
        if not value:
            return None
        normalized_items = [normalize_customfield_value(item) for item in value]
        return json.dumps(normalized_items, separators=(",", ":"))
    return str(value)


def infer_sql_type(schema_type: str | None, value: Any) -> str:
    """Infer safe Postgres/SQL column type from Jira field schema and sample value."""
    st = (schema_type or "").lower()
    if st in {"number", "float"}:
        return "DOUBLE PRECISION"
    if st == "date":
        return "DATE"
    if st == "datetime":
        return "TIMESTAMPTZ"
    if isinstance(value, bool):
        return "BOOLEAN"
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return "DOUBLE PRECISION"
    return "TEXT"


def _current_core_field_pair(fields: dict[str, Any], field_id: str) -> tuple[str | None, str | None]:
    if field_id == "status":
        obj = fields.get("status") or {}
        return (str(obj.get("id")) if obj.get("id") is not None else None, obj.get("name"))
    if field_id == "priority":
        obj = fields.get("priority") or {}
        return (str(obj.get("id")) if obj.get("id") is not None else None, obj.get("name"))
    if field_id == "assignee":
        obj = fields.get("assignee") or {}
        return (obj.get("accountId"), obj.get("displayName"))
    if field_id == "issuetype":
        obj = fields.get("issuetype") or {}
        return (str(obj.get("id")) if obj.get("id") is not None else None, obj.get("name"))
    return (None, None)


def reconstruct_field_history(
    issue: dict[str, Any],
    histories: list[dict[str, Any]],
    synced_at: datetime,
) -> list[dict[str, Any]]:
    """Emit full field-history rows including synthesized initial `issue_created` state."""
    issue_id = str(issue.get("id") or "")
    issue_key = str(issue.get("key") or "")
    fields = issue.get("fields") or {}
    created_at = parse_jira_timestamp(fields.get("created")) or synced_at
    creator = fields.get("creator") or fields.get("reporter") or {}
    creator_id = creator.get("accountId")
    creator_name = creator.get("displayName")

    def sort_key(h: dict[str, Any]) -> tuple[datetime, int]:
        dt = parse_jira_timestamp(h.get("created")) or created_at
        try:
            hid = int(h.get("id") or 0)
        except (TypeError, ValueError):
            hid = 0
        return (dt, hid)

    sorted_histories = sorted(histories, key=sort_key)
    earliest_by_field: dict[str, dict[str, Any]] = {}
    events: list[dict[str, Any]] = []

    for hist in sorted_histories:
        hist_id = str(hist.get("id") or "")
        changed_at = parse_jira_timestamp(hist.get("created")) or created_at
        author = hist.get("author") or {}
        author_id = author.get("accountId")
        author_name = author.get("displayName")

        for idx, item in enumerate(hist.get("items") or []):
            field_id = str(item.get("fieldId") or item.get("field") or f"unknown_{idx}")
            field_name = str(item.get("field") or field_id)
            if field_id not in earliest_by_field:
                earliest_by_field[field_id] = {
                    "field_name": field_name,
                    "from_value": item.get("from"),
                    "from_string": item.get("fromString"),
                }
            events.append(
                {
                    "history_id": f"{issue_key}:{hist_id}:{idx}",
                    "issue_id": issue_id,
                    "issue_key": issue_key,
                    "field_id": field_id,
                    "field_name": field_name,
                    "from_value": str(item.get("from")) if item.get("from") is not None else None,
                    "from_string": item.get("fromString"),
                    "to_value": str(item.get("to")) if item.get("to") is not None else None,
                    "to_string": item.get("toString"),
                    "author_account_id": author_id,
                    "author_display_name": author_name,
                    "changed_at": changed_at,
                    "is_initial_state": False,
                    "synced_at": synced_at,
                }
            )

    synthesized: list[dict[str, Any]] = []
    # 1. Reconstruct initial values for every field touched in changelog.
    for field_id, first in earliest_by_field.items():
        from_val = first["from_value"]
        from_str = first["from_string"]
        if (from_val is None or from_val == "") and (from_str is None or from_str == ""):
            continue
        synthesized.append(
            {
                "history_id": f"{issue_key}:created:{field_id}",
                "issue_id": issue_id,
                "issue_key": issue_key,
                "field_id": field_id,
                "field_name": first["field_name"],
                "from_value": None,
                "from_string": None,
                "to_value": str(from_val) if from_val is not None else None,
                "to_string": str(from_str) if from_str is not None else None,
                "author_account_id": creator_id,
                "author_display_name": creator_name,
                "changed_at": created_at,
                "is_initial_state": True,
                "synced_at": synced_at,
            }
        )

    # 2. For core tracked fields never changed after creation, snapshot current value as initial state.
    for core_field in CORE_TRACKED_FIELDS:
        if core_field in earliest_by_field:
            continue
        cur_val, cur_str = _current_core_field_pair(fields, core_field)
        if (cur_val is None or cur_val == "") and (cur_str is None or cur_str == ""):
            continue
        synthesized.append(
            {
                "history_id": f"{issue_key}:created:{core_field}",
                "issue_id": issue_id,
                "issue_key": issue_key,
                "field_id": core_field,
                "field_name": core_field,
                "from_value": None,
                "from_string": None,
                "to_value": cur_val,
                "to_string": cur_str,
                "author_account_id": creator_id,
                "author_display_name": creator_name,
                "changed_at": created_at,
                "is_initial_state": True,
                "synced_at": synced_at,
            }
        )

    return synthesized + events


@dataclass
class SyncBatch:
    issues: list[dict[str, Any]] = field(default_factory=list)
    issue_field_history: list[dict[str, Any]] = field(default_factory=list)
    sprints: list[dict[str, Any]] = field(default_factory=list)
    worklogs: list[dict[str, Any]] = field(default_factory=list)
    custom_fields: list[dict[str, Any]] = field(default_factory=list)
    jsm_sla_cycles: list[dict[str, Any]] = field(default_factory=list)
    customfield_types: dict[str, str] = field(default_factory=dict)
    max_updated_utc: datetime | None = None


def transform_issue_batch(
    issues_with_details: list[dict[str, Any]],
    fields_meta: list[dict[str, Any]],
    synced_at: datetime | None = None,
    include_changelog_history: bool = True,
    include_customfield_ddl: bool = True,
    include_jsm_slas: bool = True,
) -> SyncBatch:
    """Transform raw Jira Cloud issues + sub-paginated details into normalized table batches."""
    now = synced_at or datetime.now(timezone.utc)
    sprint_field_id = find_sprint_field_id(fields_meta)
    meta_by_id = {str(m.get("id")): m for m in fields_meta if m.get("id")}

    batch = SyncBatch(
        custom_fields=extract_custom_fields_catalog(fields_meta, now),
    )
    seen_sprints: dict[str, dict[str, Any]] = {}

    for entry in issues_with_details:
        issue = entry["issue"]
        histories = entry.get("histories") or []
        worklogs = entry.get("worklogs") or []
        slas = entry.get("slas") or []

        issue_id = str(issue.get("id") or "")
        issue_key = str(issue.get("key") or "")
        fields = issue.get("fields") or {}

        created_at = parse_jira_timestamp(fields.get("created"))
        updated_at = parse_jira_timestamp(fields.get("updated"))
        resolved_at = parse_jira_timestamp(fields.get("resolutiondate"))
        if updated_at and (batch.max_updated_utc is None or updated_at > batch.max_updated_utc):
            batch.max_updated_utc = updated_at

        project = fields.get("project") or {}
        issuetype = fields.get("issuetype") or {}
        status = fields.get("status") or {}
        priority = fields.get("priority") or {}
        assignee = fields.get("assignee") or {}
        reporter = fields.get("reporter") or {}
        parent = fields.get("parent") or {}
        resolution = fields.get("resolution") or {}

        # Extract sprints
        sprint_list = fields.get(sprint_field_id) or []
        sprint_ids: list[str] = []
        active_sprint_id: str | None = None
        if isinstance(sprint_list, list):
            for sp in sprint_list:
                if not isinstance(sp, dict) or sp.get("id") is None:
                    continue
                sp_id = str(sp["id"])
                sprint_ids.append(sp_id)
                if sp.get("state") == "active":
                    active_sprint_id = sp_id
                seen_sprints[sp_id] = {
                    "sprint_id": sp_id,
                    "name": str(sp.get("name") or sp_id),
                    "state": str(sp.get("state") or "") or None,
                    "board_id": str(sp.get("boardId")) if sp.get("boardId") is not None else None,
                    "goal": sp.get("goal"),
                    "start_date": parse_jira_timestamp(sp.get("startDate")),
                    "end_date": parse_jira_timestamp(sp.get("endDate")),
                    "complete_date": parse_jira_timestamp(sp.get("completeDate")),
                    "synced_at": now,
                }
        if active_sprint_id is None and sprint_ids:
            active_sprint_id = sprint_ids[-1]

        # Extract customfield_* values cleanly
        custom_map: dict[str, Any] = {}
        dynamic_cols: dict[str, Any] = {}
        for fid, raw_val in fields.items():
            if not CUSTOMFIELD_COL_RE.match(fid) or raw_val is None:
                continue
            norm_val = normalize_customfield_value(raw_val)
            if norm_val is None:
                continue
            custom_map[fid] = norm_val
            if include_customfield_ddl:
                meta = meta_by_id.get(fid) or {}
                schema_type = (meta.get("schema") or {}).get("type")
                sql_type = infer_sql_type(schema_type, norm_val)
                # Normalize scalar column value to match inferred SQL type; fall back to TEXT on mismatch.
                if sql_type == "DOUBLE PRECISION" and isinstance(norm_val, (int, float)) and not isinstance(norm_val, bool):
                    dynamic_cols[fid] = float(norm_val)
                elif sql_type == "BOOLEAN" and isinstance(norm_val, bool):
                    dynamic_cols[fid] = norm_val
                elif sql_type == "TIMESTAMPTZ":
                    parsed_dt: datetime | None = None
                    if isinstance(norm_val, str):
                        try:
                            parsed_dt = parse_jira_timestamp(norm_val)
                        except ValueError:
                            parsed_dt = None
                    if parsed_dt is not None:
                        dynamic_cols[fid] = parsed_dt
                    else:
                        sql_type = "TEXT"
                        dynamic_cols[fid] = str(norm_val)
                elif sql_type == "DATE":
                    valid_date = False
                    if isinstance(norm_val, str):
                        try:
                            date.fromisoformat(norm_val.strip())
                            valid_date = True
                        except ValueError:
                            valid_date = False
                    if valid_date:
                        dynamic_cols[fid] = norm_val.strip()
                    else:
                        sql_type = "TEXT"
                        dynamic_cols[fid] = str(norm_val)
                else:
                    sql_type = "TEXT"
                    dynamic_cols[fid] = str(norm_val) if not isinstance(norm_val, str) else norm_val
                prev_type = batch.customfield_types.get(fid)
                if prev_type is None or prev_type == sql_type:
                    batch.customfield_types[fid] = sql_type
                else:
                    batch.customfield_types[fid] = "TEXT"
                    val = dynamic_cols[fid]
                    dynamic_cols[fid] = val.isoformat() if isinstance(val, datetime) else str(val)

        issue_row: dict[str, Any] = {
            "issue_id": issue_id,
            "issue_key": issue_key,
            "project_key": str(project.get("key") or ""),
            "project_name": project.get("name"),
            "issue_type": issuetype.get("name"),
            "is_subtask": bool(issuetype.get("subtask", False)),
            "status_name": status.get("name"),
            "status_category": (status.get("statusCategory") or {}).get("name"),
            "priority_name": priority.get("name"),
            "resolution_name": resolution.get("name"),
            "summary": fields.get("summary"),
            "description_text": extract_adf_text(fields.get("description")),
            "assignee_account_id": assignee.get("accountId"),
            "assignee_display_name": assignee.get("displayName"),
            "reporter_account_id": reporter.get("accountId"),
            "reporter_display_name": reporter.get("displayName"),
            "parent_key": parent.get("key"),
            "sprint_id": active_sprint_id,
            "due_date": str(fields["duedate"]) if fields.get("duedate") else None,
            "labels_json": json.dumps(fields.get("labels") or []),
            "custom_fields_json": json.dumps(custom_map, separators=(",", ":"), sort_keys=True),
            "created_at": created_at,
            "updated_at": updated_at,
            "resolved_at": resolved_at,
            "synced_at": now,
        }
        issue_row.update(dynamic_cols)
        batch.issues.append(issue_row)

        if include_changelog_history:
            batch.issue_field_history.extend(reconstruct_field_history(issue, histories, now))

        for wl in worklogs:
            wl_id = str(wl.get("id") or "")
            if not wl_id:
                continue
            wl_author = wl.get("author") or {}
            batch.worklogs.append(
                {
                    "worklog_id": f"{issue_key}:{wl_id}",
                    "issue_id": issue_id,
                    "issue_key": issue_key,
                    "author_account_id": wl_author.get("accountId"),
                    "author_display_name": wl_author.get("displayName"),
                    "time_spent_seconds": int(wl.get("timeSpentSeconds") or 0),
                    "comment_text": extract_adf_text(wl.get("comment")),
                    "started_at": parse_jira_timestamp(wl.get("started")),
                    "updated_at": parse_jira_timestamp(wl.get("updated")),
                    "synced_at": now,
                }
            )

        if include_jsm_slas:
            for sla in slas:
                sla_id = str(sla.get("id") or sla.get("name") or "")
                sla_name = str(sla.get("name") or sla_id)
                ongoing = sla.get("ongoingCycle")
                completed = list(sla.get("completedCycles") or [])
                cycles: list[tuple[int, bool, dict[str, Any]]] = [
                    (idx, True, cyc) for idx, cyc in enumerate(completed)
                ]
                if isinstance(ongoing, dict):
                    cycles.append((len(completed), False, ongoing))
                for cyc_idx, is_completed, cyc in cycles:
                    elapsed_ms = (cyc.get("elapsedTime") or {}).get("millis")
                    goal_ms = (cyc.get("goalDuration") or {}).get("millis")
                    batch.jsm_sla_cycles.append(
                        {
                            "sla_cycle_id": f"{issue_key}:{sla_id}:{cyc_idx}",
                            "issue_id": issue_id,
                            "issue_key": issue_key,
                            "sla_name": sla_name,
                            "is_completed": is_completed,
                            "breached": bool(cyc.get("breached", False)),
                            "paused": bool(cyc.get("paused", False)),
                            "elapsed_millis": int(elapsed_ms) if elapsed_ms is not None else None,
                            "goal_millis": int(goal_ms) if goal_ms is not None else None,
                            "start_time": parse_jira_timestamp((cyc.get("startTime") or {}).get("iso8601")),
                            "stop_time": parse_jira_timestamp((cyc.get("stopTime") or {}).get("iso8601")),
                            "synced_at": now,
                        }
                    )

    # Ensure any customfield_* that fell back to TEXT mid-batch is coerced uniformly across earlier rows.
    text_customfields = [fid for fid, t in batch.customfield_types.items() if t == "TEXT"]
    if text_customfields:
        for row in batch.issues:
            for fid in text_customfields:
                if fid in row and row[fid] is not None and not isinstance(row[fid], str):
                    val = row[fid]
                    row[fid] = val.isoformat() if isinstance(val, datetime) else str(val)

    batch.sprints = list(seen_sprints.values())
    return batch
