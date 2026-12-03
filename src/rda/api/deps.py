"""FastAPI dependencies: DB session, current user and permission checks (denials are audited)."""

from __future__ import annotations

from collections.abc import Callable, Iterator

import jwt
from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer
from sqlalchemy.orm import Session

from rda.api.auth.permissions import Permission, allowed
from rda.api.auth.security import decode_token
from rda.core.audit import AuditAction, audit
from rda.core.config import Settings, get_settings
from rda.core.db import session_factory
from rda.core.storage import ObjectStore, get_store
from rda.models import User

oauth2 = OAuth2PasswordBearer(tokenUrl="/auth/token")


def get_session() -> Iterator[Session]:
    session = session_factory()()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def settings_dep() -> Settings:
    return get_settings()


def store_dep() -> ObjectStore:
    return get_store()


def current_user(
    token: str = Depends(oauth2),
    session: Session = Depends(get_session),
    settings: Settings = Depends(settings_dep),
) -> User:
    unauthorized = HTTPException(
        status.HTTP_401_UNAUTHORIZED, "Invalid or expired token.", headers={"WWW-Authenticate": "Bearer"}
    )
    try:
        payload = decode_token(settings, token)
    except jwt.PyJWTError as exc:
        raise unauthorized from exc
    user = session.get(User, payload.get("sub"))
    if user is None or not user.is_active:
        raise unauthorized
    return user


def require(permission: Permission) -> Callable[..., User]:
    def checker(user: User = Depends(current_user), session: Session = Depends(get_session)) -> User:
        if not allowed(user.role_names, permission):
            audit(
                session,
                AuditAction.PERMISSION_DENIED,
                user=user,
                object_type="permission",
                object_id=permission.value,
                outcome="denied",
            )
            session.commit()
            raise HTTPException(
                status.HTTP_403_FORBIDDEN,
                f"Your role(s) {sorted(user.role_names)} do not allow '{permission.value}'.",
            )
        return user

    return checker
