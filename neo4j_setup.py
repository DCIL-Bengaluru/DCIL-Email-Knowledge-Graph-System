"""
Neo4j Schema Setup for Graph Enhancements
==========================================
Run this ONCE after deploying the enhanced code.
It creates new indexes and relationship types needed by the 11 enhancements.

Usage:
    python neo4j_setup.py

    Or from the app:
    from neo4j_setup import run_migration
    run_migration(driver)
"""

from neo4j import GraphDatabase
import sys

NEO4J_URI  = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASS = "Neo4jGeeqo2024"


def run_migration(driver):
    """Run all schema setup steps."""
    print("=" * 60)
    print("  Neo4j Schema Migration for Graph Enhancements")
    print("=" * 60)

    with driver.session() as s:
        # ── Step 1: New constraints ──────────────────────────────────
        print("\n[1/5] Creating constraints for new node types...")
        constraints = [
            ("ProjectDocument", "id"),
            ("ProjectDocImage", "id"),
            ("InlineImage", "id"),
        ]
        for label, prop in constraints:
            try:
                s.run(f"CREATE CONSTRAINT IF NOT EXISTS "
                      f"FOR (n:{label}) REQUIRE n.{prop} IS UNIQUE")
                print(f"  ✓ {label}.{prop}")
            except Exception as e:
                print(f"  • {label}.{prop} — already exists or skipped: {e}")

        # ── Step 2: New indexes for faster lookups ───────────────────
        print("\n[2/5] Creating indexes for enhanced queries...")
        indexes = [
            ("Email", "date_time"),
            ("Email", "subject"),
            ("Email", "project_id"),
            ("Person", "name"),
            ("Decision", "description"),
            ("ActionItem", "assigned_to"),
            ("ProjectDocument", "project_id"),
            ("ProjectDocument", "filename"),
        ]
        for label, prop in indexes:
            try:
                s.run(f"CREATE INDEX IF NOT EXISTS FOR (n:{label}) ON (n.{prop})")
                print(f"  ✓ {label}.{prop}")
            except Exception as e:
                print(f"  • {label}.{prop} — {e}")

        # ── Step 3: Verify existing data ─────────────────────────────
        print("\n[3/5] Checking existing data...")
        counts = {}
        for label in ["Project", "Email", "Person", "Decision", "ActionItem",
                       "Query", "ProjectDocument", "DocumentContent",
                       "InlineImage", "ProjectDocImage"]:
            try:
                result = s.run(f"MATCH (n:{label}) RETURN count(n) as c").single()
                counts[label] = result["c"] if result else 0
            except Exception:
                counts[label] = "?"
            print(f"  {label}: {counts[label]}")

        # ── Step 4: Create auto-links for existing projects ──────────
        print("\n[4/5] Creating thread links and cross-doc references...")
        projects = s.run("MATCH (p:Project) RETURN p.id as id, p.name as name").data()

        if projects:
            from graph_enhancements import auto_link_new_content
            for proj in projects:
                pid = proj["id"]
                pname = proj.get("name", "?")
                print(f"\n  Project: {pname} ({pid[:8]})")
                try:
                    result = auto_link_new_content(driver, pid)
                    print(f"    References: {result.get('references_created', 0)}")
                    print(f"    Thread links: {result.get('thread_links_created', 0)}")
                    print(f"    Person merges: {result.get('persons_merged', 0)}")
                except Exception as e:
                    print(f"    Error: {e}")
        else:
            print("  No projects found — skipping auto-linking.")

        # ── Step 5: Verify new relationships ─────────────────────────
        print("\n[5/5] Verifying new relationships...")
        for rel_type in ["REFERENCES", "REPLY_TO", "THREAD_OF"]:
            try:
                result = s.run(
                    f"MATCH ()-[r:{rel_type}]->() RETURN count(r) as c"
                ).single()
                c = result["c"] if result else 0
                print(f"  {rel_type}: {c}")
            except Exception:
                print(f"  {rel_type}: 0")

    print("\n" + "=" * 60)
    print("  Migration complete!")
    print("=" * 60)


if __name__ == "__main__":
    print("Connecting to Neo4j...")
    driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASS))
    try:
        driver.verify_connectivity()
        print("Connected.\n")
        run_migration(driver)
    except Exception as e:
        print(f"Connection failed: {e}")
        sys.exit(1)
    finally:
        driver.close()
