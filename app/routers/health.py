from fastapi import APIRouter

router = APIRouter()


@router.get("/status")
async def healthz():
    return {"ok": True}
