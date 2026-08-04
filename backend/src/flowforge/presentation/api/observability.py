"""Observability endpoints: the Prometheus scrape target."""

from typing import Annotated

from fastapi import APIRouter, Depends, Response

from flowforge.observability.metrics import Metrics
from flowforge.presentation.api.dependencies import get_metrics

router = APIRouter(tags=["observability"])

_PROMETHEUS_MEDIA_TYPE = "text/plain; version=0.0.4; charset=utf-8"


@router.get("/metrics", include_in_schema=False)
async def metrics(
    metrics: Annotated[Metrics, Depends(get_metrics)],
) -> Response:
    """Render the Prometheus text exposition format for scraping."""
    return Response(
        content=metrics.render(),
        media_type=_PROMETHEUS_MEDIA_TYPE,
    )
