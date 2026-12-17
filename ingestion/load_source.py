from pathlib import Path

from walmart_lakehouse_ml.db import get_neon_connection

BASE_DIR = Path(__file__).parent
DDL_FILE = BASE_DIR / "ddl" / "walmart_schema.sql"
DATA_DIR = BASE_DIR / "data"

# Orden de dependencias: Primero las tablas de dimensiones, luego hechos
TABLES = ["customers", "stores", "products",
          "employees", "orders", "order_items"]


def main() -> None:
    with get_neon_connection() as conn:
        with conn.cursor() as cur:

            # Crear tablas (idempotentes)
            ddl_sql = DDL_FILE.read_text(encoding="utf-8")
            cur.execute(ddl_sql)

            # Vaciar tablas para cargar sin duplicados
            tables_str = ", ".join(TABLES)
            cur.execute(
                f"TRUNCATE TABLE {tables_str};")

            # Cargar cada CSV con COPY
            for table in TABLES:
                csv_path = DATA_DIR / f"{table}.csv"
                copy_sql = f"COPY {table} FROM STDIN WITH (FORMAT CSV, HEADER true)"

                with csv_path.open("r", encoding="utf-8") as f:
                    with cur.copy(copy_sql) as copy:
                        while data := f.read(8192):
                            copy.write(data)

                print(f"{table}: {cur.rowcount} filas cargadas")


if __name__ == "__main__":
    main()
