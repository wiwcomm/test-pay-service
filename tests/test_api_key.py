import pytest
from fastapi import HTTPException

from app.api.deps import require_api_key
from app.config import get_settings


async def test_valid_api_key_is_accepted() -> None:
    await require_api_key(get_settings().api_key)


async def test_invalid_api_key_is_rejected() -> None:
    with pytest.raises(HTTPException) as exc_info:
        await require_api_key("definitely-wrong")

    assert exc_info.value.status_code == 401


async def test_missing_api_key_is_rejected() -> None:
    with pytest.raises(HTTPException) as exc_info:
        await require_api_key(None)

    assert exc_info.value.status_code == 401
