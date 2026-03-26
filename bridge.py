#!/usr/bin/env python3
"""
THAWNE ↔ Notion Bridge — MCP Client that connects both servers.

Syncs intelligence data between THAWNE's SQLite DB and Notion databases.
Built for the Notion MCP Hackathon.

Usage:
    python3 bridge.py status
    python3 bridge.py ingest [--dry-run] [--verbose]
    python3 bridge.py sync-entities [--dry-run] [--verbose]
    python3 bridge.py sync-developments [--dry-run] [--verbose]
    python3 bridge.py sync-sweep-reports [--dry-run] [--verbose]
    python3 bridge.py sync-all [--dry-run] [--verbose]
"""

import argparse
import asyncio
import json
import os
import sqlite3
import sys
import time
# urllib no longer needed — all calls go through MCP
from datetime import datetime, timezone
from pathlib import Path
from contextlib import asynccontextmanager

from mcp.client.session import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path(__file__).parent.resolve()
DB_PATH = PROJECT_ROOT / "data" / "thawne.db"
ENV_PATH = PROJECT_ROOT / "config" / ".env"
IDS_PATH = PROJECT_ROOT / "config" / "notion_ids.json"
VENV_PYTHON = str(PROJECT_ROOT / ".venv" / "bin" / "python3")

# ---------------------------------------------------------------------------
# Config loading
# ---------------------------------------------------------------------------

def load_env(path: Path) -> dict[str, str]:
    """Parse a .env file into a dict (no dependencies)."""
    env = {}
    if not path.exists():
        return env
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" in line:
            key, _, value = line.partition("=")
            env[key.strip()] = value.strip()
    return env


def load_config():
    """Load NOTION_TOKEN and database IDs."""
    env = load_env(ENV_PATH)
    notion_token = env.get("NOTION_TOKEN") or os.environ.get("NOTION_TOKEN")
    if not notion_token:
        print("✗ NOTION_TOKEN not found in config/.env or environment")
        sys.exit(1)

    if not IDS_PATH.exists():
        print(f"✗ {IDS_PATH} not found")
        sys.exit(1)

    config = json.loads(IDS_PATH.read_text())
    # data_sources map has the data_source_ids for MCP queries
    ds_ids = config.pop("data_sources", {})
    # Merge: db_ids for page creation, ds_ids for queries
    return notion_token, config, ds_ids


# ---------------------------------------------------------------------------
# Significance mapping
# ---------------------------------------------------------------------------

SIG_TO_LABEL = {
    "critical": "Critical",
    "high": "High",
    "medium": "Medium",
    "low": "Low",
}

SIG_TO_EMOJI = {
    "critical": "🔴",
    "high": "🟠",
    "medium": "🟡",
    "low": "🟢",
}


# ---------------------------------------------------------------------------
# THAWNE DB direct access (read-only for sync, write for ingest)
# ---------------------------------------------------------------------------

def get_db(readonly: bool = True) -> sqlite3.Connection:
    uri = f"file:{DB_PATH}{'?mode=ro' if readonly else ''}"
    conn = sqlite3.connect(uri, uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def get_all_entities() -> list[dict]:
    conn = get_db()
    try:
        rows = conn.execute(
            "SELECT * FROM entities WHERE status != 'dead' ORDER BY name"
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def get_entity_relations(entity_id: int) -> list[dict]:
    conn = get_db()
    try:
        rows = conn.execute("""
            SELECT r.relation, e2.name AS target, r.details
            FROM relations r JOIN entities e2 ON r.to_id = e2.id
            WHERE r.from_id = ?
            UNION
            SELECT r.relation || ' (inbound)', e2.name AS target, r.details
            FROM relations r JOIN entities e2 ON r.from_id = e2.id
            WHERE r.to_id = ?
        """, (entity_id, entity_id)).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def get_all_developments() -> list[dict]:
    conn = get_db()
    try:
        rows = conn.execute(
            "SELECT * FROM developments ORDER BY date DESC"
        ).fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def get_entity_names_for_ids(entity_ids_str: str) -> list[str]:
    """Resolve comma-separated entity IDs to names."""
    if not entity_ids_str:
        return []
    conn = get_db()
    try:
        ids = [i.strip() for i in entity_ids_str.split(",") if i.strip()]
        if not ids:
            return []
        placeholders = ",".join("?" * len(ids))
        rows = conn.execute(
            f"SELECT name FROM entities WHERE id IN ({placeholders})", ids
        ).fetchall()
        return [r["name"] for r in rows]
    finally:
        conn.close()


def get_sweep_stats_for_date(date_str: str) -> dict:
    """Count entities and developments created on a given date."""
    conn = get_db()
    try:
        new_entities = conn.execute(
            "SELECT COUNT(*) FROM entities WHERE first_seen = ?", (date_str,)
        ).fetchone()[0]
        new_devs = conn.execute(
            "SELECT COUNT(*) FROM developments WHERE date = ?", (date_str,)
        ).fetchone()[0]
        return {"new_entities": new_entities, "new_developments": new_devs}
    finally:
        conn.close()


def get_counts() -> dict:
    conn = get_db()
    try:
        entities = conn.execute(
            "SELECT COUNT(*) FROM entities WHERE status != 'dead'"
        ).fetchone()[0]
        developments = conn.execute(
            "SELECT COUNT(*) FROM developments"
        ).fetchone()[0]
        return {"entities": entities, "developments": developments}
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# MCP connection helpers
# ---------------------------------------------------------------------------

@asynccontextmanager
async def connect_thawne():
    """Connect to THAWNE MCP server via stdio."""
    params = StdioServerParameters(
        command=VENV_PYTHON,
        args=["server.py"],
        cwd=str(PROJECT_ROOT),
    )
    async with stdio_client(params) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            yield session


@asynccontextmanager
async def connect_notion(token: str):
    """Connect to Notion MCP server via stdio."""
    params = StdioServerParameters(
        command="npx",
        args=["-y", "@notionhq/notion-mcp-server"],
        env={**os.environ, "NOTION_TOKEN": token},
    )
    async with stdio_client(params) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            yield session


@asynccontextmanager
async def connect_both(token: str):
    """Connect to both MCP servers."""
    async with connect_thawne() as thawne:
        async with connect_notion(token) as notion:
            yield thawne, notion


# ---------------------------------------------------------------------------
# Notion helpers
# ---------------------------------------------------------------------------

async def notion_call(session: ClientSession, tool: str, args: dict, verbose: bool = False):
    """Call a Notion MCP tool and return parsed JSON result."""
    if verbose:
        print(f"  → Notion: {tool}({json.dumps(args, default=str)[:200]})")
    result = await session.call_tool(tool, args)
    # Result content is a list of TextContent
    text = ""
    for content in result.content:
        if hasattr(content, "text"):
            text += content.text
    try:
        parsed = json.loads(text)
        # Check for Notion API errors
        if isinstance(parsed, dict) and parsed.get("object") == "error":
            err_msg = parsed.get("message", "Unknown error")
            print(f"  ✗ Notion API error ({parsed.get('status', '?')}): {err_msg}")
            return {"_error": True, "message": err_msg, "status": parsed.get("status")}
        return parsed
    except (json.JSONDecodeError, TypeError):
        return text


async def notion_query_db(session: ClientSession, data_source_id: str,
                          filter_obj: dict | None = None, verbose: bool = False) -> list[dict]:
    """Query a Notion database via MCP API-query-data-source."""
    args = {"data_source_id": data_source_id}
    if filter_obj:
        args["filter"] = filter_obj
    result = await notion_call(session, "API-query-data-source", args, verbose)
    if isinstance(result, dict) and "results" in result:
        return result["results"]
    elif isinstance(result, list):
        return result
    return []


async def notion_read_page_content(session: ClientSession, page_id: str, 
                                    verbose: bool = False) -> str:
    """Read all block children of a page via MCP and return as plain text."""
    result = await notion_call(session, "API-get-block-children", 
                                {"block_id": page_id, "page_size": 100}, verbose)
    if not isinstance(result, dict) or "results" not in result:
        return ""
    blocks = result["results"]
    text_parts = []
    for block in blocks:
        btype = block.get('type', '')
        block_data = block.get(btype, {})
        rich_text = block_data.get('rich_text', [])
        text = ''.join(rt.get('plain_text', '') for rt in rich_text)
        if text:
            text_parts.append(text)
    return '\n'.join(text_parts)


async def notion_create_page(session: ClientSession, database_id: str,
                             properties: dict, verbose: bool = False) -> dict:
    """Create a page in a Notion database."""
    args = {
        "parent": {"database_id": database_id},
        "properties": properties,
    }
    return await notion_call(session, "API-post-page", args, verbose)


async def notion_update_page(session: ClientSession, page_id: str,
                             properties: dict, verbose: bool = False) -> dict:
    """Update an existing Notion page."""
    args = {
        "page_id": page_id,
        "properties": properties,
    }
    return await notion_call(session, "API-patch-page", args, verbose)


async def notion_set_page_content(session: ClientSession, page_id: str,
                                  blocks: list[dict], verbose: bool = False) -> dict:
    """Set block children on a page."""
    args = {
        "block_id": page_id,
        "children": blocks,
    }
    return await notion_call(session, "API-patch-block-children", args, verbose)


def rate_limit_sleep():
    """Sleep to respect Notion rate limits (~3 req/sec)."""
    time.sleep(0.5)


# ---------------------------------------------------------------------------
# Notion property helpers
# ---------------------------------------------------------------------------

def prop_title(text: str) -> dict:
    return {"title": [{"text": {"content": text or ""}}]}


def prop_rich_text(text: str) -> dict:
    return {"rich_text": [{"text": {"content": (text or "")[:2000]}}]}


def prop_select(value: str) -> dict:
    return {"select": {"name": value}}


def prop_number(n) -> dict:
    return {"number": n}


def prop_date(date_str: str) -> dict:
    return {"date": {"start": date_str}}


def prop_url(url: str) -> dict:
    if url:
        return {"url": url}
    return {"url": None}


def extract_prop_text(page: dict, prop_name: str) -> str:
    """Extract text from a Notion page property."""
    props = page.get("properties", {})
    prop = props.get(prop_name, {})
    prop_type = prop.get("type", "")

    if prop_type == "title":
        parts = prop.get("title", [])
        return "".join(p.get("plain_text", "") for p in parts)
    elif prop_type == "rich_text":
        parts = prop.get("rich_text", [])
        return "".join(p.get("plain_text", "") for p in parts)
    elif prop_type == "select":
        sel = prop.get("select")
        return sel.get("name", "") if sel else ""
    elif prop_type == "number":
        return str(prop.get("number", ""))
    elif prop_type == "url":
        return prop.get("url") or ""
    elif prop_type == "date":
        d = prop.get("date")
        return d.get("start", "") if d else ""
    return ""


# ---------------------------------------------------------------------------
# Notion block helpers
# ---------------------------------------------------------------------------

def heading_block(text: str, level: int = 2) -> dict:
    key = f"heading_{level}"
    return {
        "object": "block",
        "type": key,
        key: {"rich_text": [{"type": "text", "text": {"content": text}}]},
    }


def paragraph_block(text: str) -> dict:
    # Notion blocks have a 2000-char limit per rich text element
    chunks = [text[i:i+2000] for i in range(0, len(text), 2000)] if text else [""]
    return {
        "object": "block",
        "type": "paragraph",
        "paragraph": {
            "rich_text": [
                {"type": "text", "text": {"content": chunk}}
                for chunk in chunks
            ]
        },
    }


def bulleted_block(text: str) -> dict:
    return {
        "object": "block",
        "type": "bulleted_list_item",
        "bulleted_list_item": {
            "rich_text": [{"type": "text", "text": {"content": text[:2000]}}]
        },
    }


def divider_block() -> dict:
    return {"object": "block", "type": "divider", "divider": {}}


# ---------------------------------------------------------------------------
# Command: status
# ---------------------------------------------------------------------------

async def cmd_status(args):
    token, db_ids, ds_ids = load_config()
    thawne_counts = get_counts()

    print("╔══════════════════════════════════════════╗")
    print("║     THAWNE ↔ Notion Bridge — Status      ║")
    print("╚══════════════════════════════════════════╝")
    print()
    print(f"  THAWNE DB: {DB_PATH}")
    print(f"  Entities:     {thawne_counts['entities']}")
    print(f"  Developments: {thawne_counts['developments']}")
    print()

    print("  Connecting to Notion MCP server...")
    try:
        async with connect_notion(token) as notion:
            # Count entities in Notion
            entities_pages = await notion_query_db(notion, ds_ids["entities"], verbose=args.verbose)
            print(f"  Notion Entities DB:     {len(entities_pages)} pages")
            rate_limit_sleep()

            # Count developments in Notion
            devs_pages = await notion_query_db(notion, ds_ids["developments"], verbose=args.verbose)
            print(f"  Notion Developments DB: {len(devs_pages)} pages")
            rate_limit_sleep()

            # Count pending inbox items
            inbox_filter = {
                "property": "Status",
                "select": {"equals": "New"}
            }
            inbox_pages = await notion_query_db(
                notion, ds_ids["intel_inbox"], inbox_filter, verbose=args.verbose
            )
            print(f"  Intel Inbox (New):      {len(inbox_pages)} items")
            print()

            # Summary
            e_diff = thawne_counts["entities"] - len(entities_pages)
            d_diff = thawne_counts["developments"] - len(devs_pages)
            if e_diff > 0:
                print(f"  → {e_diff} entities need syncing to Notion")
            if d_diff > 0:
                print(f"  → {d_diff} developments need syncing to Notion")
            if len(inbox_pages) > 0:
                print(f"  → {len(inbox_pages)} inbox items ready to ingest")
            if e_diff <= 0 and d_diff <= 0 and len(inbox_pages) == 0:
                print("  ✓ Everything appears in sync")

    except Exception as e:
        print(f"  ✗ Notion connection failed: {e}")
        if args.verbose:
            import traceback
            traceback.print_exc()

    print()


# ---------------------------------------------------------------------------
# Command: ingest (Notion Intel Inbox → THAWNE)
# ---------------------------------------------------------------------------

async def cmd_ingest(args):
    token, db_ids, ds_ids = load_config()

    print("═══ Ingest: Notion Intel Inbox → THAWNE ═══")
    print()

    async with connect_both(token) as (thawne, notion):
        # Query inbox and filter client-side (MCP data source API filter unreliable)
        all_inbox = await notion_query_db(
            notion, ds_ids["intel_inbox"], verbose=args.verbose
        )
        inbox_items = [
            item for item in all_inbox
            if extract_prop_text(item, "Status") in ("New", "Updated")
        ]

        if not inbox_items:
            print(f"  No new/updated inbox items to ingest. ({len(all_inbox)} total items in inbox)")
            return

        new_count = sum(1 for i in inbox_items if extract_prop_text(i, "Status") == "New")
        updated_count = sum(1 for i in inbox_items if extract_prop_text(i, "Status") == "Updated")
        print(f"  Found {len(inbox_items)} item(s) ({new_count} new, {updated_count} updated)")
        print()

        ingested = 0
        rejected = 0
        errors = 0

        for item in inbox_items:
            page_id = item.get("id", "")
            name = extract_prop_text(item, "Name")
            url = extract_prop_text(item, "URL")
            notes = extract_prop_text(item, "Notes")
            source = extract_prop_text(item, "Source")

            if not name:
                print(f"  ⊘ Skipping item {page_id[:8]}... (no name)")
                continue

            print(f"  Processing: {name}")

            # Read page body content (where the actual intel is pasted)
            page_content = await notion_read_page_content(notion, page_id, verbose=args.verbose)
            if page_content:
                # Combine page content with notes
                notes = (notes or "") + "\n" + page_content
                if args.verbose:
                    print(f"    Page content: {len(page_content)} chars")

            # Determine if this is a sweep (large structured content) or single intel item
            is_sweep = len(notes or "") > 1000 and any(
                marker in (notes or "").lower() 
                for marker in ["official & major", "defi & infrastructure", "apps & projects",
                               "developer activity", "notable builders", "alpha & farming",
                               "community sentiment", "competitor"]
            )

            if args.dry_run:
                if is_sweep:
                    print(f"    [DRY RUN] Detected as SWEEP ({len(notes)} chars)")
                    print(f"    [DRY RUN] Would save as development in THAWNE")
                    print(f"    [DRY RUN] Would save sweep report to data/processed/")
                else:
                    print(f"    [DRY RUN] Single intel item")
                    print(f"    [DRY RUN] Would insert entity '{name}' into THAWNE")
                print(f"    [DRY RUN] Would mark inbox item as Ingested")
                ingested += 1
                continue

            try:
                conn = get_db(readonly=False)
                try:
                    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")

                    if is_sweep:
                        # Check for existing sweep development with same headline pattern + date
                        sweep_headline = f"Grok Sweep — {name}"
                        existing_sweep = conn.execute(
                            "SELECT id FROM developments WHERE headline LIKE ? AND date = ?",
                            (f"Grok Sweep — {name}%", today),
                        ).fetchone()
                        if existing_sweep:
                            print(f"    ⊘ Sweep already exists for today (dev #{existing_sweep[0]}), skipping insert")
                            # Still mark as Ingested in Notion
                            rate_limit_sleep()
                            await notion_update_page(
                                notion, page_id,
                                {"Status": prop_select("Ingested")},
                                verbose=args.verbose,
                            )
                            print(f"    ✓ Marked as Ingested (duplicate)")
                            skipped += 1
                            continue

                        # Save as a development entry
                        sweep_filename = f"{today}-sweep-notion.md"
                        conn.execute(
                            "INSERT INTO developments (headline, detail, date, significance, "
                            "category, entity_ids, sweep_file, created_at) "
                            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                            (
                                f"Grok Sweep — {name}",
                                notes,
                                today,
                                "medium",
                                "ecosystem",
                                None,
                                sweep_filename,
                                today,
                            ),
                        )
                        conn.commit()

                        # Also save to sweep reports directory
                        sweep_dir = PROJECT_ROOT / "data" / "processed"
                        sweep_dir.mkdir(parents=True, exist_ok=True)
                        sweep_file = sweep_dir / f"{today}-sweep-notion.md"
                        with open(sweep_file, "w") as f:
                            f.write(f"# {name}\n\n{notes}")
                        print(f"    ✓ Saved sweep as development + {sweep_file.name}")
                        action = "sweep ingested"

                    else:
                        # Single intel item — check if entity exists
                        item_status = extract_prop_text(item, "Status")
                        existing = conn.execute(
                            "SELECT id FROM entities WHERE LOWER(name) = LOWER(?)", (name,)
                        ).fetchone()

                        if existing:
                            if item_status == "Updated":
                                # Re-ingest: overwrite description and notes
                                conn.execute(
                                    "UPDATE entities SET description = ?, "
                                    "url = COALESCE(?, url), "
                                    "last_updated = ? WHERE id = ?",
                                    (
                                        notes[:500] if notes else None,
                                        url or None,
                                        today,
                                        existing[0],
                                    ),
                                )
                                if notes and len(notes) > 500:
                                    conn.execute(
                                        "UPDATE entities SET notes = ? WHERE id = ?",
                                        (notes, existing[0]),
                                    )
                                conn.commit()
                                action = "re-ingested (overwritten)"
                            else:
                                # New item, existing entity: append
                                conn.execute(
                                    "UPDATE entities SET notes = COALESCE(notes, '') || ? || ?, "
                                    "last_updated = ? WHERE id = ?",
                                    (
                                        "\n--- Ingested from Notion ---\n",
                                        notes or "",
                                        today,
                                        existing[0],
                                    ),
                                )
                                conn.commit()
                                action = "updated (appended)"
                        else:
                            conn.execute(
                                "INSERT INTO entities (name, type, description, url, notes, "
                                "ecosystem, status, first_seen, last_updated, tags) "
                                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                                (
                                    name, "project",
                                    notes[:500] if notes else "Ingested from Intel Inbox",
                                    url or None,
                                    f"Source: {source}" if source else None,
                                    "unknown", "unknown", today, today, None,
                                ),
                            )
                            conn.commit()
                            action = "created"
                finally:
                    conn.close()

                # Mark as Ingested in Notion
                rate_limit_sleep()
                await notion_update_page(
                    notion, page_id,
                    {"Status": prop_select("Ingested")},
                    verbose=args.verbose,
                )
                print(f"    ✓ {action.capitalize()} in THAWNE, marked as Ingested")
                ingested += 1

            except Exception as e:
                print(f"    ✗ Ingest failed: {e}")
                if args.verbose:
                    import traceback
                    traceback.print_exc()
                errors += 1

            rate_limit_sleep()

        print()
        print(f"  Summary: {ingested} ingested, {rejected} rejected, {errors} errors")


# ---------------------------------------------------------------------------
# Command: sync-entities (THAWNE → Notion)
# ---------------------------------------------------------------------------

async def cmd_sync_entities(args):
    token, db_ids, ds_ids = load_config()

    print("═══ Sync Entities: THAWNE → Notion ═══")
    print()

    entities = get_all_entities()
    print(f"  THAWNE entities: {len(entities)}")

    async with connect_notion(token) as notion:
        # Get existing Notion entities
        notion_pages = await notion_query_db(notion, ds_ids["entities"], verbose=args.verbose)
        rate_limit_sleep()

        # Build lookup by THAWNE ID
        notion_by_thawne_id = {}
        for page in notion_pages:
            tid = extract_prop_text(page, "THAWNE ID")
            if tid:
                notion_by_thawne_id[tid] = page

        print(f"  Notion entities: {len(notion_pages)} ({len(notion_by_thawne_id)} with THAWNE ID)")
        print()

        created = 0
        updated = 0
        skipped = 0

        for entity in entities:
            eid = str(entity["id"])
            name = entity["name"]
            sig_label = SIG_TO_LABEL.get(entity.get("status", ""), "")

            # Entity properties for Notion
            # Map THAWNE status to Notion Significance select
            sig_map = {"critical": "Critical", "high": "High", "medium": "Medium", "low": "Low"}
            sig_value = sig_map.get(entity.get("status", "").lower(), "Medium")
            properties = {
                "Name": prop_title(name),
                "Type": prop_select(entity["type"]),
                "Significance": prop_select(sig_value),
                "THAWNE ID": prop_number(int(eid)),
                "Last Synced": prop_date(datetime.now(timezone.utc).isoformat()),
            }
            if entity.get("tags"):
                properties["Tags"] = {"multi_select": [{"name": t.strip()} for t in entity["tags"].split(",") if t.strip()]}

            # Build page content blocks
            blocks = []
            if entity.get("description"):
                blocks.append(heading_block("Description", 2))
                blocks.append(paragraph_block(entity["description"]))

            # Relations
            relations = get_entity_relations(entity["id"])
            if relations:
                blocks.append(divider_block())
                blocks.append(heading_block("Relations", 2))
                for rel in relations:
                    detail = f" — {rel['details']}" if rel.get("details") else ""
                    blocks.append(bulleted_block(f"{rel['relation']}: {rel['target']}{detail}"))

            if entity.get("notes"):
                blocks.append(divider_block())
                blocks.append(heading_block("Analyst Notes", 2))
                blocks.append(paragraph_block(entity["notes"]))

            existing_page = notion_by_thawne_id.get(eid)

            if existing_page:
                # Check if update needed: compare Last Synced date vs THAWNE last_updated
                # Last Synced is stored as ISO datetime; extract date portion for comparison
                notion_synced_raw = extract_prop_text(existing_page, "Last Synced")
                notion_synced_date = notion_synced_raw[:10] if notion_synced_raw else ""
                thawne_updated = entity.get("last_updated", "")

                # Only skip if Last Synced date is strictly AFTER last_updated
                # Same-day or older → always re-sync (it's cheap)
                if notion_synced_date > thawne_updated and thawne_updated:
                    if args.verbose:
                        print(f"  ⊘ {name} — up to date (synced: {notion_synced_date}, updated: {thawne_updated})")
                    skipped += 1
                    continue

                page_id = existing_page["id"]
                if args.dry_run:
                    print(f"  [DRY RUN] Would update: {name} (THAWNE #{eid})")
                    updated += 1
                    continue

                await notion_update_page(notion, page_id, properties, verbose=args.verbose)
                rate_limit_sleep()
                if blocks:
                    await notion_set_page_content(notion, page_id, blocks, verbose=args.verbose)
                    rate_limit_sleep()
                print(f"  ✓ Updated: {name}")
                updated += 1

            else:
                if args.dry_run:
                    print(f"  [DRY RUN] Would create: {name} ({entity['type']}, {entity.get('ecosystem', '?')})")
                    created += 1
                    continue

                result = await notion_create_page(
                    notion, db_ids["entities"], properties, verbose=args.verbose
                )
                rate_limit_sleep()

                if isinstance(result, dict) and result.get("_error"):
                    print(f"  ✗ Failed: {name}")
                    skipped += 1
                    continue

                # Add content blocks
                if blocks and isinstance(result, dict) and result.get("id"):
                    await notion_set_page_content(
                        notion, result["id"], blocks, verbose=args.verbose
                    )
                    rate_limit_sleep()

                print(f"  ✓ Created: {name}")
                created += 1

        print()
        print(f"  Summary: {created} created, {updated} updated, {skipped} skipped")


# ---------------------------------------------------------------------------
# Command: sync-developments (THAWNE → Notion)
# ---------------------------------------------------------------------------

async def cmd_sync_developments(args):
    token, db_ids, ds_ids = load_config()

    print("═══ Sync Developments: THAWNE → Notion ═══")
    print()

    developments = get_all_developments()
    print(f"  THAWNE developments: {len(developments)}")

    async with connect_notion(token) as notion:
        # Get existing Notion developments
        notion_pages = await notion_query_db(notion, ds_ids["developments"], verbose=args.verbose)
        rate_limit_sleep()

        # Build lookup by THAWNE ID
        notion_by_thawne_id = {}
        for page in notion_pages:
            tid = extract_prop_text(page, "THAWNE ID")
            if tid:
                notion_by_thawne_id[tid] = page

        print(f"  Notion developments: {len(notion_pages)} ({len(notion_by_thawne_id)} with THAWNE ID)")
        print()

        created = 0
        updated = 0
        skipped = 0

        for dev in developments:
            did = str(dev["id"])
            headline = dev["headline"]
            sig = dev.get("significance", "medium")
            emoji = SIG_TO_EMOJI.get(sig, "⚪")
            sig_label = SIG_TO_LABEL.get(sig, "Medium")

            # Resolve entity names
            entity_names = get_entity_names_for_ids(dev.get("entity_ids", ""))

            properties = {
                "Headline": prop_title(f"{emoji} {headline}"),
                "Date": prop_date(dev["date"]),
                "Significance": prop_select(sig_label),
                "THAWNE ID": prop_number(int(did)),
                "Last Synced": prop_date(datetime.now(timezone.utc).isoformat()),
            }
            if entity_names:
                properties["Entities"] = prop_rich_text(", ".join(entity_names))

            # Page content
            blocks = []
            if dev.get("detail"):
                blocks.append(paragraph_block(dev["detail"]))
            if entity_names:
                blocks.append(divider_block())
                blocks.append(heading_block("Linked Entities", 3))
                for en in entity_names:
                    blocks.append(bulleted_block(en))

            existing_page = notion_by_thawne_id.get(did)

            if existing_page:
                # Check if update needed: compare Last Synced date vs development date/created_at
                notion_synced_raw = extract_prop_text(existing_page, "Last Synced")
                notion_synced_date = notion_synced_raw[:10] if notion_synced_raw else ""
                thawne_dev_date = dev.get("created_at", dev.get("date", ""))

                # Only skip if Last Synced date is strictly AFTER the development date
                if notion_synced_date > thawne_dev_date and thawne_dev_date:
                    if args.verbose:
                        print(f"  ⊘ {headline[:60]} — up to date (synced: {notion_synced_date})")
                    skipped += 1
                    continue

                page_id = existing_page["id"]
                if args.dry_run:
                    print(f"  [DRY RUN] Would update: [{dev['date']}] {emoji} {headline[:60]}")
                    updated += 1
                    continue

                await notion_update_page(notion, page_id, properties, verbose=args.verbose)
                rate_limit_sleep()
                if blocks:
                    await notion_set_page_content(notion, page_id, blocks, verbose=args.verbose)
                    rate_limit_sleep()
                print(f"  ✓ Updated: [{dev['date']}] {headline[:60]}")
                updated += 1
                continue

            if args.dry_run:
                print(f"  [DRY RUN] Would create: [{dev['date']}] {emoji} {headline[:60]}")
                created += 1
                continue

            result = await notion_create_page(
                notion, db_ids["developments"], properties, verbose=args.verbose
            )
            rate_limit_sleep()

            if isinstance(result, dict) and result.get("_error"):
                print(f"  ✗ Failed: [{dev['date']}] {headline[:60]}")
                skipped += 1
                continue

            if blocks and isinstance(result, dict) and result.get("id"):
                await notion_set_page_content(
                    notion, result["id"], blocks, verbose=args.verbose
                )
                rate_limit_sleep()

            print(f"  ✓ Created: [{dev['date']}] {headline[:60]}")
            created += 1

        print()
        print(f"  Summary: {created} created, {updated} updated, {skipped} skipped")


# ---------------------------------------------------------------------------
# Sweep file parser
# ---------------------------------------------------------------------------

def parse_sweep_file(filepath: Path) -> dict:
    """Parse a sweep markdown file into structured data."""
    text = filepath.read_text()
    lines = text.splitlines()

    # Extract date from filename (YYYY-MM-DD-sweep.md)
    fname = filepath.name
    date_str = fname[:10]  # YYYY-MM-DD

    # Extract summary (bold line, usually line 3)
    summary = ""
    for line in lines[1:6]:
        stripped = line.strip()
        if stripped.startswith("**") and stripped.endswith("**"):
            summary = stripped.strip("*").strip()
            break

    # Extract section headers and count bullet items per section
    sections = {}
    current_section = None
    for line in lines:
        if line.startswith("## "):
            current_section = line[3:].strip()
            sections[current_section] = 0
        elif current_section and line.strip().startswith("- "):
            sections[current_section] = sections.get(current_section, 0) + 1

    # Build key findings from summary
    key_findings = summary

    return {
        "date": date_str,
        "summary": summary,
        "key_findings": key_findings,
        "sections": sections,
        "full_text": text,
        "filename": fname,
    }


# ---------------------------------------------------------------------------
# Command: sync-sweep-reports (sweep files → Notion Sweep Reports DB)
# ---------------------------------------------------------------------------

async def cmd_sync_sweep_reports(args):
    token, db_ids, ds_ids = load_config()

    print("═══ Sync Sweep Reports → Notion ═══")
    print()

    # Find all sweep files
    sweep_dir = PROJECT_ROOT / "data" / "processed"
    sweep_files = sorted(sweep_dir.glob("*-sweep.md"))
    # Exclude notion-ingested sweeps (those are already from Notion)
    sweep_files = [f for f in sweep_files if "-sweep-notion" not in f.name]

    if not sweep_files:
        print("  No sweep files found in data/processed/")
        return

    print(f"  Found {len(sweep_files)} sweep files")

    async with connect_notion(token) as notion:
        # Get existing Notion sweep reports
        notion_pages = await notion_query_db(notion, ds_ids["sweep_reports"], verbose=args.verbose)
        rate_limit_sleep()

        # Build lookup by date (Date is the title property)
        notion_by_date = {}
        for page in notion_pages:
            page_date = extract_prop_text(page, "Date")
            if page_date:
                notion_by_date[page_date.strip()[:10]] = page

        print(f"  Notion sweep reports: {len(notion_pages)} ({len(notion_by_date)} with dates)")
        print()

        created = 0
        updated = 0
        skipped = 0

        for sweep_file in sweep_files:
            parsed = parse_sweep_file(sweep_file)
            date = parsed["date"]
            stats = get_sweep_stats_for_date(date)

            # Sweep title for the Name/title property
            sweep_title = f"Tempo Daily Sweep — {date}"

            properties = {
                "Date": prop_title(date),
                "New Entities": prop_number(stats["new_entities"]),
                "New Developments": prop_number(stats["new_developments"]),
                "Key Findings": prop_rich_text(parsed["key_findings"][:2000]),
            }

            # Build page content: full sweep report as blocks
            # Split into sections to stay within Notion block limits
            blocks = []
            report_lines = parsed["full_text"].splitlines()
            current_text = []

            for line in report_lines:
                if line.startswith("# ") and not line.startswith("## "):
                    # Main title — use as heading
                    if current_text:
                        blocks.append(paragraph_block("\n".join(current_text)))
                        current_text = []
                    blocks.append(heading_block(line[2:].strip(), 2))
                elif line.startswith("## "):
                    if current_text:
                        blocks.append(paragraph_block("\n".join(current_text)))
                        current_text = []
                    blocks.append(heading_block(line[3:].strip(), 2))
                elif line.startswith("### "):
                    if current_text:
                        blocks.append(paragraph_block("\n".join(current_text)))
                        current_text = []
                    blocks.append(heading_block(line[4:].strip(), 3))
                elif line.strip().startswith("- **"):
                    # Bold bullet — key development item
                    if current_text:
                        blocks.append(paragraph_block("\n".join(current_text)))
                        current_text = []
                    blocks.append(bulleted_block(line.strip()[2:]))
                elif line.strip().startswith("- "):
                    if current_text:
                        blocks.append(paragraph_block("\n".join(current_text)))
                        current_text = []
                    blocks.append(bulleted_block(line.strip()[2:]))
                elif line.strip():
                    current_text.append(line)
                else:
                    if current_text:
                        blocks.append(paragraph_block("\n".join(current_text)))
                        current_text = []

            if current_text:
                blocks.append(paragraph_block("\n".join(current_text)))

            # Notion API limit: max 100 blocks per append
            if len(blocks) > 100:
                blocks = blocks[:100]

            existing_page = notion_by_date.get(date)

            if existing_page:
                page_id = existing_page["id"]
                # Sweep reports don't change after creation — skip
                if args.verbose:
                    print(f"  ⊘ {date} — already exists")
                skipped += 1
                continue

            else:
                if args.dry_run:
                    print(f"  [DRY RUN] Would create: {date} ({len(blocks)} blocks)")
                    created += 1
                    continue

                result = await notion_create_page(
                    notion, db_ids["sweep_reports"], properties, verbose=args.verbose
                )
                rate_limit_sleep()

                if isinstance(result, dict) and result.get("_error"):
                    print(f"  ✗ Failed: {date}")
                    skipped += 1
                    continue

                if blocks and isinstance(result, dict) and result.get("id"):
                    await notion_set_page_content(
                        notion, result["id"], blocks, verbose=args.verbose
                    )
                    rate_limit_sleep()

                print(f"  ✓ Created: {date} ({stats['new_entities']} entities, {stats['new_developments']} developments)")
                created += 1

        print()
        print(f"  Summary: {created} created, {updated} updated, {skipped} skipped")


# ---------------------------------------------------------------------------
# Command: sync-all
# ---------------------------------------------------------------------------

async def cmd_sync_all(args):
    print("═══ Full Sync ═══")
    print()
    await cmd_ingest(args)
    print()
    await cmd_sync_entities(args)
    print()
    await cmd_sync_developments(args)
    print()
    await cmd_sync_sweep_reports(args)
    print()
    print("═══ Full sync complete ═══")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="THAWNE ↔ Notion Bridge — Sync intelligence between THAWNE and Notion",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Show what would happen without writing",
    )
    parser.add_argument(
        "--verbose", "-v", action="store_true",
        help="Detailed logging output",
    )

    subparsers = parser.add_subparsers(dest="command", help="Command to run")
    # Each subparser inherits parent's flags
    parent = argparse.ArgumentParser(add_help=False)
    parent.add_argument("--dry-run", action="store_true", help="Show what would happen without writing")
    parent.add_argument("--verbose", "-v", action="store_true", help="Detailed logging output")
    subparsers.add_parser("status", parents=[parent], help="Show sync status and counts")
    subparsers.add_parser("ingest", parents=[parent], help="Ingest Notion Intel Inbox → THAWNE")
    subparsers.add_parser("sync-entities", parents=[parent], help="Sync THAWNE entities → Notion")
    subparsers.add_parser("sync-developments", parents=[parent], help="Sync THAWNE developments → Notion")
    subparsers.add_parser("sync-sweep-reports", parents=[parent], help="Sync sweep reports → Notion")
    subparsers.add_parser("sync-all", parents=[parent], help="Run ingest + sync-entities + sync-developments + sync-sweep-reports")

    args = parser.parse_args()

    if not args.command:
        parser.print_help()
        sys.exit(1)

    commands = {
        "status": cmd_status,
        "ingest": cmd_ingest,
        "sync-entities": cmd_sync_entities,
        "sync-developments": cmd_sync_developments,
        "sync-sweep-reports": cmd_sync_sweep_reports,
        "sync-all": cmd_sync_all,
    }

    try:
        asyncio.run(commands[args.command](args))
    except KeyboardInterrupt:
        print("\n  Interrupted.")
        sys.exit(130)
    except Exception as e:
        print(f"\n✗ Error: {e}")
        if args.verbose or "--verbose" in sys.argv:
            import traceback
            traceback.print_exc()
        sys.exit(1)


if __name__ == "__main__":
    main()
