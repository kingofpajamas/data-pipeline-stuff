from fastapi import APIRouter, Depends, Query
from typing import Optional
from services.data_service import DataService, get_data_service

router = APIRouter()

@router.get("/daily")
async def daily_stats(
    date: Optional[str] = Query(None),
    service: DataService = Depends(get_data_service)
):
    """Returns per-day article counts per source."""
    return service.get_daily_stats(date=date)

@router.get("/sections")
async def section_stats(service: DataService = Depends(get_data_service)):
    """Returns article counts broken down by section."""
    return service.get_section_stats()
