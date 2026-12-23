import csv
import random
from datetime import datetime, timedelta
from pathlib import Path

SEED = 42
FECHA_CORTE = datetime(2026, 12, 22)  # día del archivo histórico
DIAS_MARGEN = 15  # antigüedad mínima del pedido para que quepa una reseña
N_HISTORICO = 1500
N_NUEVAS = 50
N_CORREGIDAS = 5

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
REVIEWS_DIR = DATA_DIR / "reviews"

COLUMNAS = [
    "review_id",
    "order_item_id",
    "rating",
    "review_text",
    "review_timestamp",
    "updated_timestamp",
]

TEXTOS_POR_RATING = {
    1: [
        "Producto defectuoso, no cumple con lo esperado.",
        "Muy mala experiencia, llegó dañado y tardó demasiado.",
        "Pésima calidad, solicité devolución de inmediato.",
    ],
    2: [
        "Calidad regular, esperaba mucho más por el precio.",
        "El empaque venía maltratado y el producto tiene fallas menores.",
        "No estoy satisfecho, funciona a medias.",
    ],
    3: [
        "Producto aceptable, cumple su función básica.",
        "Bien a secas, ni excelente ni terrible.",
        "Entrega puntual, aunque la calidad es promedio.",
    ],
    4: [
        "Buen producto, buena relación calidad-precio.",
        "Muy satisfecho con la compra, llegó en buen estado.",
        "Cumple perfectamente con la descripción, recomendado.",
    ],
    5: [
        "Excelente calidad, superó mis expectativas por completo.",
        "Increíble producto y entrega súper rápida. Lo volvería a comprar.",
        "Todo perfecto, 100% recomendado.",
    ],
}


def cargar_lineas_elegibles() -> list[dict]:
    """Lee orders y order_items una sola vez y filtra pedidos válidos antes del corte."""
    limite_pedido = FECHA_CORTE - timedelta(days=DIAS_MARGEN)
    pedidos_validos: dict[str, dict] = {}

    with open(DATA_DIR / "orders.csv", mode="r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            estado = row["order_status"].strip()
            if estado not in ("Completed", "Returned"):
                continue

            # Soporta formato ISO con o sin microsegundos / zona horaria
            ts_str = row["order_timestamp"].strip().replace("T", " ")[:19]
            order_dt = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")

            if order_dt <= limite_pedido:
                pedidos_validos[row["order_id"].strip()] = {
                    "order_status": estado,
                    "order_dt": order_dt,
                }

    lineas_elegibles: list[dict] = []
    with open(DATA_DIR / "order_items.csv", mode="r", encoding="utf-8", newline="") as f:
        for row in csv.DictReader(f):
            order_id = row["order_id"].strip()
            pedido = pedidos_validos.get(order_id)
            if pedido is not None:
                lineas_elegibles.append(
                    {
                        "order_item_id": int(row["order_item_id"]),
                        "order_status": pedido["order_status"],
                        "order_dt": pedido["order_dt"],
                    }
                )

    return lineas_elegibles


def crear_resena(
    review_id: int,
    linea: dict,
    rng: random.Random,
    fecha_maxima: datetime,
    fecha_minima: datetime | None = None,
) -> dict:
    """Genera una reseña realista con sesgo de rating según estado del pedido."""
    if linea["order_status"] == "Returned":
        # Sesgo fuerte hacia calificaciones bajas (1-2)
        pesos = [45, 35, 12, 5, 3]
    else:
        pesos = [4, 6, 15, 35, 40]  # Sesgo hacia calificaciones altas (4-5)

    rating = rng.choices([1, 2, 3, 4, 5], weights=pesos, k=1)[0]
    review_text = rng.choice(TEXTOS_POR_RATING[rating])

    inicio = fecha_minima if fecha_minima is not None else (
        linea["order_dt"] + timedelta(days=1))
    if inicio >= fecha_maxima:
        # Mejor fallar que inventar una reseña anterior a la compra
        raise ValueError(
            f"Sin margen para reseñar order_item_id={linea['order_item_id']}")

    segundos_rango = int((fecha_maxima - inicio).total_seconds())
    review_dt = inicio + timedelta(seconds=rng.randint(0, segundos_rango))
    ts_formateado = review_dt.strftime("%Y-%m-%d %H:%M:%S")

    return {
        "review_id": review_id,
        "order_item_id": linea["order_item_id"],
        "rating": rating,
        "review_text": review_text,
        "review_timestamp": ts_formateado,
        "updated_timestamp": ts_formateado,
    }


def escribir_csv(ruta: Path, filas: list[dict]) -> None:
    """Escribe un CSV con encoding UTF-8 y sin líneas en blanco en Windows."""
    ruta.parent.mkdir(parents=True, exist_ok=True)
    with open(ruta, mode="w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNAS)
        writer.writeheader()
        writer.writerows(filas)


def main() -> None:
    rng = random.Random(SEED)
    lineas = cargar_lineas_elegibles()

    # Cada archivo cubre hasta el último segundo de su día
    inicio_dia_2 = FECHA_CORTE + timedelta(days=1)
    fecha_max_dia_1 = inicio_dia_2 - timedelta(seconds=1)
    fecha_max_dia_2 = fecha_max_dia_1 + timedelta(days=1)

    # Una sola muestra sin repetición: ninguna línea se reseña dos veces
    muestra = rng.sample(lineas, N_HISTORICO + N_NUEVAS)
    lineas_dia_1 = muestra[:N_HISTORICO]
    lineas_nuevas_dia_2 = muestra[N_HISTORICO:]

    # 1) Histórico
    resenas_dia_1 = [
        crear_resena(review_id=idx, linea=linea, rng=rng,
                     fecha_maxima=fecha_max_dia_1)
        for idx, linea in enumerate(lineas_dia_1, start=1)
    ]

    # 2) Incremental: reseñas nuevas + correcciones del día 1
    resenas_nuevas = [
        crear_resena(
            review_id=idx,
            linea=linea,
            rng=rng,
            fecha_maxima=fecha_max_dia_2,
            fecha_minima=inicio_dia_2,
        )
        for idx, linea in enumerate(lineas_nuevas_dia_2, start=N_HISTORICO + 1)
    ]

    # Corregimos reseñas del día 1: mismo review_id, otro rating y updated_timestamp posterior
    indices_a_corregir = rng.sample(range(len(resenas_dia_1)), N_CORREGIDAS)
    resenas_corregidas = []
    for idx in indices_a_corregir:
        original = resenas_dia_1[idx].copy()
        ratings_alternativos = [r for r in [
            1, 2, 3, 4, 5] if r != original["rating"]]
        nuevo_rating = rng.choice(ratings_alternativos)
        nuevo_ts = inicio_dia_2 + timedelta(seconds=rng.randint(0, 86399))

        original["rating"] = nuevo_rating
        original["review_text"] = rng.choice(TEXTOS_POR_RATING[nuevo_rating])
        original["updated_timestamp"] = nuevo_ts.strftime("%Y-%m-%d %H:%M:%S")
        resenas_corregidas.append(original)

    resenas_dia_2 = resenas_nuevas + resenas_corregidas

    ruta_dia_1 = REVIEWS_DIR / f"reviews_{FECHA_CORTE:%Y-%m-%d}.csv"
    ruta_dia_2 = REVIEWS_DIR / f"reviews_{inicio_dia_2:%Y-%m-%d}.csv"

    escribir_csv(ruta_dia_1, resenas_dia_1)
    escribir_csv(ruta_dia_2, resenas_dia_2)

    print(f"Líneas elegibles encontradas: {len(lineas)}")
    print(f"Generado {ruta_dia_1.name}: {len(resenas_dia_1)} filas")
    print(
        f"Generado {ruta_dia_2.name}: {len(resenas_dia_2)} filas "
        f"({len(resenas_nuevas)} nuevas + {len(resenas_corregidas)} corregidas)")


if __name__ == "__main__":
    main()
