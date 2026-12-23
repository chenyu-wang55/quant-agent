"""Read-only access to the isolated virtual account, never operational orders."""
from fastapi import APIRouter, HTTPException

from services.research import paper_runtime

router = APIRouter(tags=["virtual-paper-research"])


@router.get("/research/paper/overview")
def paper_overview() -> dict:
    try:
        return paper_runtime.overview()
    except (ValueError, OSError, TypeError, KeyError) as exc:
        raise HTTPException(status_code=503, detail="paper archive integrity check failed") from exc
