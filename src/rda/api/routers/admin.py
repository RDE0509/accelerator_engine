"""Auth, users, connections, templates, datasets, catalog and audit endpoints."""

from __future__ import annotations

from typing import Any

import yaml
from fastapi import APIRouter, Depends, HTTPException, Query, status
from fastapi.security import OAuth2PasswordRequestForm
from sqlalchemy import select
from sqlalchemy.orm import Session

from rda.api.auth.permissions import Permission
from rda.api.auth.security import create_token, hash_password, verify_password
from rda.api.deps import current_user, get_session, require, settings_dep
from rda.api.schemas.models import (
    AuditOut,
    CatalogOut,
    ConnectionCreate,
    ConnectionOut,
    DatasetCreate,
    DatasetOut,
    LineageOut,
    TemplateCreate,
    TemplateOut,
    TokenOut,
    UserCreate,
    UserOut,
)
from rda.core.audit import AuditAction, audit
from rda.core.config import Settings
from rda.core.connections import ConnectionSecret, get_connection_store
from rda.models import AuditLog, CatalogEntry, Connection, Dataset, LineageEdge, Role, Run, Template, User
from rda.pipeline.dataset_config import DatasetConfigModel
from rda.pipeline.registry import latest_config, register_template_version, save_config

router = APIRouter()


def user_out(u: User) -> UserOut:
    return UserOut(
        id=u.id,
        username=u.username,
        email=u.email,
        roles=sorted(u.role_names),
        is_active=u.is_active,
        created_at=u.created_at,
    )


def dataset_by_ref(session: Session, ref: str) -> Dataset:
    ds = session.get(Dataset, ref) or session.scalar(select(Dataset).where(Dataset.name == ref))
    if ds is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"Dataset '{ref}' not found.")
    return ds


def dataset_out(session: Session, ds: Dataset) -> DatasetOut:
    out = DatasetOut.model_validate(ds)
    try:
        cfg = latest_config(session, ds.id)
        out.config_version, out.config = cfg.version, cfg.content
    except Exception:  # noqa: S110
        pass
    return out


# ---- auth / users -----------------------------------------------------------------------------------


@router.post("/auth/token", response_model=TokenOut, tags=["auth"])
def login(
    form: OAuth2PasswordRequestForm = Depends(),
    session: Session = Depends(get_session),
    settings: Settings = Depends(settings_dep),
) -> TokenOut:
    user = session.scalar(select(User).where(User.username == form.username))
    if user is None or not user.is_active or not verify_password(form.password, user.password_hash):
        audit(
            session,
            AuditAction.LOGIN,
            user=user,
            object_type="user",
            object_id=form.username,
            outcome="denied",
        )
        session.commit()
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "Wrong username or password.")
    audit(session, AuditAction.LOGIN, user=user, object_type="user", object_id=user.id)
    roles = sorted(user.role_names)
    return TokenOut(
        access_token=create_token(settings, user.id, roles),
        roles=roles,
        expires_in_minutes=settings.jwt_expiry_minutes,
    )


@router.get("/users/me", response_model=UserOut, tags=["users"])
def me(user: User = Depends(current_user)) -> UserOut:
    return user_out(user)


@router.post("/users", response_model=UserOut, status_code=201, tags=["users"])
def create_user(
    body: UserCreate,
    session: Session = Depends(get_session),
    admin: User = Depends(require(Permission.CREATE_USERS)),
) -> UserOut:
    if session.scalar(select(User).where(User.username == body.username)):
        raise HTTPException(status.HTTP_409_CONFLICT, f"User '{body.username}' already exists.")
    roles = [session.scalar(select(Role).where(Role.name == r.value)) for r in body.roles]
    if any(r is None for r in roles):
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, "Unknown role; run `rda seed` first.")
    user = User(
        username=body.username,
        email=body.email,
        password_hash=hash_password(body.password.get_secret_value()),
        roles=[r for r in roles if r],
    )
    session.add(user)
    session.flush()
    audit(
        session,
        AuditAction.USER_CREATE,
        user=admin,
        object_type="user",
        object_id=user.id,
        details={"username": user.username, "roles": [r.value for r in body.roles]},
    )
    return user_out(user)


@router.get("/users", response_model=list[UserOut], tags=["users"])
def list_users(
    session: Session = Depends(get_session), _: User = Depends(require(Permission.CREATE_USERS))
) -> list[UserOut]:
    return [user_out(u) for u in session.scalars(select(User)).all()]


# ---- connections ---------------------------------------------------------------------------------------


@router.post("/connections", response_model=ConnectionOut, status_code=201, tags=["connections"])
def register_connection(
    body: ConnectionCreate,
    session: Session = Depends(get_session),
    settings: Settings = Depends(settings_dep),
    admin: User = Depends(require(Permission.REGISTER)),
) -> ConnectionOut:
    if session.scalar(select(Connection).where(Connection.name == body.name)):
        raise HTTPException(status.HTTP_409_CONFLICT, f"Connection '{body.name}' already exists.")
    secret = ConnectionSecret(
        name=body.name,
        kind=body.kind,
        host=body.host,
        port=body.port,
        database=body.database,
        username=body.username,
        password=body.password.get_secret_value() if body.password else None,
    )
    get_connection_store(settings).put(secret)
    conn = Connection(
        name=body.name,
        kind=body.kind,
        host=body.host,
        port=body.port,
        database=body.database,
        store=settings.connection_store,
        description=body.description,
        created_by=admin.id,
    )
    session.add(conn)
    session.flush()
    audit(session, AuditAction.CONNECTION_REGISTER, user=admin, object_type="connection", object_id=conn.name)
    return ConnectionOut.model_validate(conn)


@router.get("/connections", response_model=list[ConnectionOut], tags=["connections"])
def list_connections(
    session: Session = Depends(get_session), _: User = Depends(require(Permission.REGISTER))
) -> list[ConnectionOut]:
    return [ConnectionOut.model_validate(c) for c in session.scalars(select(Connection)).all()]


# ---- templates ------------------------------------------------------------------------------------------


def _template_out(session: Session, t: Template) -> TemplateOut:
    from rda.models import TemplateVersion

    versions = session.scalars(select(TemplateVersion).where(TemplateVersion.template_id == t.id)).all()
    return TemplateOut(
        name=t.name,
        title=t.title,
        versions=[
            {
                "version": v.version,
                "rule_set_version": v.rule_set_version,
                "created_at": v.created_at.isoformat(),
            }
            for v in versions
        ],
    )


@router.get("/templates", response_model=list[TemplateOut], tags=["templates"])
def list_templates(
    session: Session = Depends(get_session), _: User = Depends(require(Permission.READ_STATUS))
) -> list[TemplateOut]:
    return [_template_out(session, t) for t in session.scalars(select(Template)).all()]


@router.get("/templates/{name}", tags=["templates"])
def get_template(
    name: str,
    version: str | None = None,
    session: Session = Depends(get_session),
    _: User = Depends(require(Permission.READ_STATUS)),
) -> dict[str, Any]:
    from rda.pipeline.registry import get_template_version

    tv = get_template_version(session, name, version)
    return {
        "name": name,
        "version": tv.version,
        "rule_set_version": tv.rule_set_version,
        "content": tv.content,
    }


@router.post("/templates", response_model=TemplateOut, status_code=201, tags=["templates"])
def register_template(
    body: TemplateCreate,
    session: Session = Depends(get_session),
    admin: User = Depends(require(Permission.REGISTER)),
) -> TemplateOut:
    content = body.content or (yaml.safe_load(body.yaml) if body.yaml else None)
    if not isinstance(content, dict):
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY, "Provide the template as 'content' or 'yaml'."
        )
    tv = register_template_version(session, content, admin)
    audit(
        session,
        AuditAction.TEMPLATE_REGISTER,
        user=admin,
        object_type="template",
        object_id=f"{content.get('name')}@{tv.version}",
    )
    t = session.get(Template, tv.template_id)
    assert t is not None
    return _template_out(session, t)


# ---- datasets ---------------------------------------------------------------------------------------------


@router.post("/datasets", response_model=DatasetOut, status_code=201, tags=["datasets"])
def register_dataset(
    body: DatasetCreate,
    session: Session = Depends(get_session),
    settings: Settings = Depends(settings_dep),
    admin: User = Depends(require(Permission.REGISTER)),
) -> DatasetOut:
    if session.scalar(select(Dataset).where(Dataset.name == body.name)):
        raise HTTPException(status.HTTP_409_CONFLICT, f"Dataset '{body.name}' already exists.")
    if body.config.source.kind == "database" and not session.scalar(
        select(Connection).where(Connection.name == body.config.source.connection)
    ):  # type: ignore[union-attr]
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_ENTITY, "Unknown connection; register it first.")
    ds = Dataset(
        name=body.name,
        company=body.company or settings.company,
        template_name=body.config.template,
        source_kind=body.config.source.kind,
        owner=body.owner or body.config.owner,
        created_by=admin.id,
    )
    session.add(ds)
    session.flush()
    save_config(session, ds, body.config, admin)
    audit(
        session,
        AuditAction.DATASET_REGISTER,
        user=admin,
        object_type="dataset",
        object_id=ds.id,
        details={"name": ds.name, "template": ds.template_name},
    )
    return dataset_out(session, ds)


@router.put("/datasets/{dataset_ref}/config", response_model=DatasetOut, tags=["datasets"])
def update_dataset_config(
    dataset_ref: str,
    body: DatasetConfigModel,
    session: Session = Depends(get_session),
    admin: User = Depends(require(Permission.REGISTER)),
) -> DatasetOut:
    ds = dataset_by_ref(session, dataset_ref)
    if body.source.kind != ds.source_kind:
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_ENTITY, "The source kind of a dataset cannot change."
        )
    cfg = save_config(session, ds, body, admin)
    ds.template_name = body.template
    audit(
        session,
        AuditAction.DATASET_CONFIG,
        user=admin,
        object_type="dataset",
        object_id=ds.id,
        details={"version": cfg.version},
    )
    return dataset_out(session, ds)


@router.get("/datasets", response_model=list[DatasetOut], tags=["datasets"])
def list_datasets(
    session: Session = Depends(get_session), _: User = Depends(require(Permission.READ_STATUS))
) -> list[DatasetOut]:
    return [dataset_out(session, d) for d in session.scalars(select(Dataset)).all()]


@router.get("/datasets/{dataset_ref}", response_model=DatasetOut, tags=["datasets"])
def get_dataset(
    dataset_ref: str,
    session: Session = Depends(get_session),
    _: User = Depends(require(Permission.READ_STATUS)),
) -> DatasetOut:
    return dataset_out(session, dataset_by_ref(session, dataset_ref))


@router.get("/datasets/{dataset_ref}/lineage", response_model=list[LineageOut], tags=["lineage"])
def dataset_lineage(
    dataset_ref: str,
    session: Session = Depends(get_session),
    _: User = Depends(require(Permission.READ_STATUS)),
) -> list[LineageOut]:
    ds = dataset_by_ref(session, dataset_ref)
    run_ids = select(Run.id).where(Run.dataset_id == ds.id)
    edges = session.scalars(
        select(LineageEdge).where(LineageEdge.run_id.in_(run_ids)).order_by(LineageEdge.id)
    ).all()
    return [LineageOut.model_validate(e) for e in edges]


# ---- catalog / audit --------------------------------------------------------------------------------------


@router.get("/catalog", response_model=list[CatalogOut], tags=["catalog"])
def list_catalog(
    session: Session = Depends(get_session), _: User = Depends(require(Permission.READ_STATUS))
) -> list[CatalogOut]:
    return [CatalogOut.model_validate(c) for c in session.scalars(select(CatalogEntry)).all()]


@router.get("/catalog/{dataset_ref}", response_model=CatalogOut, tags=["catalog"])
def get_catalog(
    dataset_ref: str,
    session: Session = Depends(get_session),
    _: User = Depends(require(Permission.READ_STATUS)),
) -> CatalogOut:
    ds = dataset_by_ref(session, dataset_ref)
    entry = session.get(CatalogEntry, ds.id)
    if entry is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Dataset has not been published yet.")
    return CatalogOut.model_validate(entry)


@router.get("/audit", response_model=list[AuditOut], tags=["audit"])
def read_audit(
    action: str | None = None,
    object_id: str | None = None,
    limit: int = Query(200, le=5000),
    session: Session = Depends(get_session),
    user: User = Depends(require(Permission.READ_AUDIT)),
) -> list[AuditOut]:
    q = select(AuditLog).order_by(AuditLog.id.desc()).limit(limit)
    if action:
        q = q.where(AuditLog.action == action)
    if object_id:
        q = q.where(AuditLog.object_id == object_id)
    rows = [AuditOut.model_validate(a) for a in session.scalars(q).all()]
    audit(
        session,
        AuditAction.AUDIT_READ,
        user=user,
        object_type="audit_log",
        object_id=None,
        details={"action": action, "object_id": object_id, "returned": len(rows)},
    )
    return rows
