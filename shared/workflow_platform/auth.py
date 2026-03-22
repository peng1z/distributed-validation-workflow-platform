from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from workflow_platform.config import Settings
from workflow_platform.models import JobRun
from workflow_platform.service_context import AppContext

bearer_scheme = HTTPBearer(auto_error=False)


@dataclass
class Principal:
    subject: str
    role: str

    @property
    def is_admin(self) -> bool:
        return self.role == "admin"

    @property
    def is_worker(self) -> bool:
        return self.role == "worker"


def _unauthorized(detail: str = "Authentication required.") -> HTTPException:
    return HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=detail)


def _forbidden(detail: str = "Forbidden.") -> HTTPException:
    return HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail=detail)


def resolve_principal(settings: Settings, token: str) -> Optional[Principal]:
    if token == settings.admin_api_key:
        return Principal(subject="admin", role="admin")

    for operator_name, api_key in settings.operator_api_keys.items():
        if token == api_key:
            return Principal(subject=operator_name, role="operator")

    for worker_id, api_key in settings.worker_api_keys.items():
        if token == api_key:
            return Principal(subject=worker_id, role="worker")

    return None


async def get_principal(
    request: Request,
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(bearer_scheme),
) -> Principal:
    if credentials is None or not credentials.credentials:
        raise _unauthorized()

    context: AppContext = request.app.state.context
    principal = resolve_principal(context.settings, credentials.credentials)
    if principal is None:
        raise _unauthorized("Invalid bearer token.")
    return principal


async def require_operator(principal: Principal = Depends(get_principal)) -> Principal:
    if principal.role not in {"admin", "operator"}:
        raise _forbidden("Operator credentials required.")
    return principal


async def require_admin(principal: Principal = Depends(get_principal)) -> Principal:
    if not principal.is_admin:
        raise _forbidden("Admin credentials required.")
    return principal


async def require_worker(principal: Principal = Depends(get_principal)) -> Principal:
    if not principal.is_worker:
        raise _forbidden("Worker credentials required.")
    return principal


def ensure_run_access(run: JobRun, principal: Principal) -> None:
    if principal.is_admin:
        return
    if run.submitted_by != principal.subject:
        raise _forbidden("You do not have access to this run.")
