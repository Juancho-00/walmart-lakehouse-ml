import os

import psycopg
from dotenv import load_dotenv

# Variables obligatorias para conectarse a Neon (ver .env.example).
NEON_VARS = (
    "NEON_HOST",
    "NEON_PORT",
    "NEON_DB",
    "NEON_USER",
    "NEON_PASSWORD",
    "NEON_SSLMODE",
)


def get_neon_connection() -> psycopg.Connection:
    """Carga las variables de .env y devuelve una conexión a la base de origen en Neon."""

    load_dotenv()

    missing = [var for var in NEON_VARS if not os.getenv(var)]
    if missing:
        raise RuntimeError(
            f"Faltan variables de entorno para Neon: {', '.join(missing)}. "
            "Revisar archivo .env."
        )

    return psycopg.connect(
        host=os.environ["NEON_HOST"],
        port=os.environ["NEON_PORT"],
        dbname=os.environ["NEON_DB"],
        user=os.environ["NEON_USER"],
        password=os.environ["NEON_PASSWORD"],
        sslmode=os.environ["NEON_SSLMODE"],
        connect_timeout=10,  # margen para el arranque inicial de Neon
        options="-c TimeZone=UTC",
    )
