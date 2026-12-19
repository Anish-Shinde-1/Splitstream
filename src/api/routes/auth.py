"""
SplitStream User Authentication & PostgreSQL SLA Tier Validation Routes.
Guarantees all SLA entitlements are relationally validated
against PostgreSQL durable records, preventing client-side tier forging.
"""

import os
import secrets
from typing import Optional
from fastapi import APIRouter, HTTPException, Header
from pydantic import BaseModel, EmailStr

from src.core.database import get_user_by_email, get_all_users, upsert_user

router = APIRouter(prefix="/api/v1/auth", tags=["Authentication & User Management"])


class LoginRequest(BaseModel):
    email: str


class UpdateTierRequest(BaseModel):
    email: str
    subscription_tier: Optional[str] = None
    tier: Optional[str] = None

    def get_tier(self) -> str:
        t = self.subscription_tier or self.tier or "premium"
        return t.strip().lower()


@router.get("/users")
async def list_registered_users():
    """
    Returns all registered users with their verified PostgreSQL subscription tiers.
    """
    try:
        users = get_all_users()
        # Convert UUID and datetime to string for JSON serialization
        for u in users:
            u["user_id"] = str(u.get("user_id"))
            if u.get("created_at"):
                u["created_at"] = str(u["created_at"])
        return {"users": users}
    except Exception as err:
        raise HTTPException(status_code=500, detail=f"Database query error: {err}")


@router.post("/login")
async def login_user(payload: LoginRequest):
    """
    Authenticates or provisions a user in PostgreSQL and returns their
    durable, verified subscription SLA tier.
    """
    clean_email = payload.email.strip().lower()
    if not clean_email or "@" not in clean_email:
        raise HTTPException(status_code=400, detail="Invalid email format provided.")

    try:
        user = get_user_by_email(clean_email)
        if not user:
            raise HTTPException(status_code=404, detail="Could not retrieve or create user.")
        return {
            "status": "authenticated",
            "user_id": str(user["user_id"]),
            "email": user["email"],
            "subscription_tier": user["subscription_tier"].lower(),
            "message": f"Authenticated via PostgreSQL as {user['subscription_tier'].upper()} tier.",
        }
    except Exception as err:
        raise HTTPException(status_code=500, detail=f"Authentication error: {err}")


@router.post("/tier")
async def update_subscription_tier(
    payload: UpdateTierRequest,
    x_admin_key: Optional[str] = Header(default=None, alias="X-Admin-Key"),
):
    """
    Updates a user's SLA tier in PostgreSQL (e.g. upgrading to 'premium' or downgrading to 'free').
    Requires X-Admin-Key matching ADMIN_API_KEY unless DEMO_MODE=true.
    """
    demo_mode = os.getenv("DEMO_MODE", "false").strip().lower() == "true"
    admin_key = os.getenv("ADMIN_API_KEY", "")
    if not demo_mode:
        if not admin_key or not x_admin_key or not secrets.compare_digest(x_admin_key, admin_key):
            raise HTTPException(status_code=403, detail="Forbidden: valid X-Admin-Key required to modify SLA tier.")
    clean_email = payload.email.strip().lower()
    clean_tier = payload.get_tier()
    if clean_tier not in ("free", "premium"):
        raise HTTPException(status_code=400, detail="Invalid subscription tier. Must be 'free' or 'premium'.")

    try:
        user = upsert_user(clean_email, subscription_tier=clean_tier)
        return {
            "status": "updated",
            "user_id": str(user["user_id"]),
            "email": user["email"],
            "subscription_tier": user["subscription_tier"].lower(),
        }
    except Exception as err:
        raise HTTPException(status_code=500, detail=f"Database tier update error: {err}")
