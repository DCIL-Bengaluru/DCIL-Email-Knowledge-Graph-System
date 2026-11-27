"""
auth.py  —  DCIL Mail KG  —  Authentication Module
====================================================
Handles user registration, login, and JWT verification.
Used by main.py (FastAPI) for all protected endpoints.
"""

import os
import sqlite3
import uuid
import bcrypt
import jwt
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional

from fastapi import Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials

# ── Config ─────────────────────────────────────────────────────
JWT_SECRET          = os.getenv("JWT_SECRET", "dcil-mail-kg-change-this-secret-2026")
JWT_ALGORITHM       = "HS256"
JWT_EXPIRE_HOURS    = 10
DB_PATH             = Path(os.getenv("DB_PATH", "kg_local.db"))

security = HTTPBearer()


# ══════════════════════════════════════════════════════════════
#  DATABASE HELPERS
# ══════════════════════════════════════════════════════════════

def get_db():
    c = sqlite3.connect(DB_PATH)
    c.row_factory = sqlite3.Row
    return c


def init_user_tables():
    """Create users table and migrate projects table to add user_id."""
    with get_db() as c:
        # Users table
        c.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id          TEXT PRIMARY KEY,
                username    TEXT NOT NULL UNIQUE,
                email       TEXT NOT NULL UNIQUE,
                password_hash TEXT NOT NULL,
                created_at  TEXT NOT NULL,
                agent_url   TEXT DEFAULT 'http://localhost:7000'
            )
        """)

        # Migrate projects: add user_id column if missing
        try:
            c.execute("ALTER TABLE projects ADD COLUMN user_id TEXT REFERENCES users(id)")
            print("  [Auth] Migrated: added user_id to projects table")
        except Exception:
            pass  # column already exists

        # Create a default admin user if no users exist
        existing = c.execute("SELECT COUNT(*) as n FROM users").fetchone()["n"]
        if existing == 0:
            uid = str(uuid.uuid4())
            hashed = bcrypt.hashpw(b"admin123", bcrypt.gensalt()).decode()
            now = datetime.utcnow().isoformat()
            c.execute(
                "INSERT INTO users (id, username, email, password_hash, created_at) VALUES (?,?,?,?,?)",
                (uid, "admin", "admin@dcil.local", hashed, now)
            )
            print("  [Auth] Created default admin user — username: admin / password: admin123")
            print("  [Auth] ⚠️  CHANGE THIS PASSWORD after first login!")

            # Assign all existing projects to admin
            c.execute("UPDATE projects SET user_id = ? WHERE user_id IS NULL", (uid,))
            print(f"  [Auth] Assigned existing projects to admin user")


# ══════════════════════════════════════════════════════════════
#  USER CRUD
# ══════════════════════════════════════════════════════════════

def create_user(username: str, email: str, password: str) -> dict:
    """Register a new user. Returns user dict or raises HTTPException."""
    if len(password) < 6:
        raise HTTPException(400, "Password must be at least 6 characters")
    if len(username) < 3:
        raise HTTPException(400, "Username must be at least 3 characters")

    uid     = str(uuid.uuid4())
    hashed  = bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()
    now     = datetime.utcnow().isoformat()

    try:
        with get_db() as c:
            c.execute(
                "INSERT INTO users (id, username, email, password_hash, created_at) VALUES (?,?,?,?,?)",
                (uid, username.strip().lower(), email.strip().lower(), hashed, now)
            )
        return {"id": uid, "username": username, "email": email, "created_at": now}
    except sqlite3.IntegrityError as e:
        if "username" in str(e):
            raise HTTPException(409, "Username already taken")
        if "email" in str(e):
            raise HTTPException(409, "Email already registered")
        raise HTTPException(409, "User already exists")


def authenticate_user(username: str, password: str) -> Optional[dict]:
    """Check credentials. Returns user dict if valid, None if not."""
    with get_db() as c:
        row = c.execute(
            "SELECT * FROM users WHERE username = ?",
            (username.strip().lower(),)
        ).fetchone()

    if not row:
        return None
    if not bcrypt.checkpw(password.encode(), row["password_hash"].encode()):
        return None

    return dict(row)


def update_agent_url(user_id: str, agent_url: str):
    """Store the Windows agent URL for this user."""
    with get_db() as c:
        c.execute("UPDATE users SET agent_url = ? WHERE id = ?", (agent_url, user_id))


def get_user_by_id(user_id: str) -> Optional[dict]:
    with get_db() as c:
        row = c.execute("SELECT * FROM users WHERE id = ?", (user_id,)).fetchone()
    return dict(row) if row else None


# ══════════════════════════════════════════════════════════════
#  JWT TOKENS
# ══════════════════════════════════════════════════════════════

def create_token(user_id: str, username: str) -> str:
    payload = {
        "sub":      user_id,
        "username": username,
        "exp":      datetime.utcnow() + timedelta(hours=JWT_EXPIRE_HOURS),
        "iat":      datetime.utcnow(),
    }
    return jwt.encode(payload, JWT_SECRET, algorithm=JWT_ALGORITHM)


def decode_token(token: str) -> dict:
    try:
        return jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALGORITHM])
    except jwt.ExpiredSignatureError:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Token expired — please log in again")
    except jwt.InvalidTokenError:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Invalid token")


# ══════════════════════════════════════════════════════════════
#  FASTAPI DEPENDENCY
# ══════════════════════════════════════════════════════════════

def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(security)) -> dict:
    """FastAPI dependency — inject into any protected route."""
    payload = decode_token(credentials.credentials)
    user    = get_user_by_id(payload["sub"])
    if not user:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "User not found")
    return user
