"""HTTP routes for tenant usage reads. Endpoints are added in the read-API PR."""

from fastapi import APIRouter

router = APIRouter(prefix="/v1", tags=["usage"])
