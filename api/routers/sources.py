from fastapi import APIRouter, Depends
from services.data_service import DataService, get_data_service

router = APIRouter()

@router.get("/")
async def list_sources(service: DataService = Depends(get_data_service)):
    """Returns list of available sources and their article counts."""
    return service.get_sources_summary()
