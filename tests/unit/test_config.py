import pytest

from app.config import Settings


@pytest.mark.parametrize(
    "raw",
    [
        "postgres://u:p@h:5432/db",
        "postgresql://u:p@h:5432/db",
        "postgresql+asyncpg://u:p@h:5432/db",
    ],
)
def test_database_url_is_normalised_to_asyncpg(raw: str) -> None:
    assert Settings(database_url=raw).database_url == "postgresql+asyncpg://u:p@h:5432/db"
