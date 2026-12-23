"""Interactive observation dashboard, served locally without external assets."""
from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import HTMLResponse, Response

router = APIRouter(tags=["price-research-dashboard"])
PAGE = Path(__file__).with_name("observer.html").read_text()


@router.get("/dashboard/price-research", response_class=HTMLResponse)
def price_research_page() -> str:
    return PAGE


@router.get("/dashboard/observer.css")
def observer_style() -> Response:
    return Response(Path(__file__).with_name("observer.css").read_bytes(), media_type="text/css")


@router.get("/dashboard/observer.js")
def observer_script() -> Response:
    return Response(Path(__file__).with_name("observer.js").read_bytes(), media_type="application/javascript")
