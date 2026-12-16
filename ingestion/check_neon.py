from walmart_lakehouse_ml.db import get_neon_connection


def main() -> None:
    with get_neon_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT version(), current_database(), now();")
            version, database, server_time = cur.fetchone()
            print(f"Versión:  {version}")
            print(f"Base:     {database}")
            print(f"Hora UTC: {server_time.isoformat()}")


if __name__ == "__main__":
    main()
