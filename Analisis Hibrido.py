import time
import random
import multiprocessing as mp
import threading
from typing import List, Dict, Tuple, Any

# Configuración del experimento
NUM_TRANSACCIONES = 2_000_000
CATEGORIAS = ("ALIMENTOS", "TECNOLOGIA", "SERVICIOS", "SALUD")
UMBRAL_FRAUDE = 9500.0


def generar_dataset(n: int, semilla: int = 42) -> List[Tuple[int, str, float]]:
    """Genera un dataset sintético reproducible de n transacciones: (id, categoria, monto)."""
    rng = random.Random(semilla)
    cats = CATEGORIAS
    return [
        (i, cats[i & 3], round(rng.uniform(10.0, 10000.0), 2))
        for i in range(n)
    ]


def combinar_metricas(destino: Dict[str, Any], origen: Dict[str, Any]) -> None:
    """Función auxiliar de reducción (Reduce) para fusionar diccionarios de resultados."""
    destino["total_monto"] += origen["total_monto"]
    destino["conteo"] += origen["conteo"]
    destino["alertas_fraude"] += origen["alertas_fraude"]
    for cat in CATEGORIAS:
        destino["por_categoria"][cat] += origen["por_categoria"][cat]


def crear_estado_vacio() -> Dict[str, Any]:
    return {
        "total_monto": 0.0,
        "conteo": 0,
        "alertas_fraude": 0,
        "por_categoria": {cat: 0.0 for cat in CATEGORIAS},
    }


# ==============================================================================
# ESCENARIO 1: EJECUCIÓN SECUENCIAL PURA (Bucle for estándar)
# ==============================================================================
def ejecutar_secuencial(dataset: List[Tuple[int, str, float]]) -> Dict[str, Any]:
    resultado = crear_estado_vacio()
    total_monto = 0.0
    conteo = 0
    alertas = 0
    por_cat = {cat: 0.0 for cat in CATEGORIAS}

    for _, cat, monto in dataset:
        total_monto += monto
        conteo += 1
        por_cat[cat] += monto
        if monto >= UMBRAL_FRAUDE:
            alertas += 1

    resultado["total_monto"] = round(total_monto, 2)
    resultado["conteo"] = conteo
    resultado["alertas_fraude"] = alertas
    resultado["por_categoria"] = {k: round(v, 2) for k, v in por_cat.items()}
    return resultado


# ==============================================================================
# NIVEL MICRO (MEMORIA COMPARTIDA): Procesamiento multihilo dentro de cada nodo
# ==============================================================================
def _worker_hilo(
    sub_fragmento: List[Tuple[int, str, float]],
    estado_compartido_nodo: Dict[str, Any],
    lock_nodo: threading.Lock,
) -> None:
    """
    Cada hilo procesa su porción en variables privadas (sin contención) y usa
    el Lock atómico únicamente al final para consolidar en la memoria del nodo.
    """
    local_monto = 0.0
    local_conteo = 0
    local_alertas = 0
    local_cat = {cat: 0.0 for cat in CATEGORIAS}

    for _, cat, monto in sub_fragmento:
        local_monto += monto
        local_conteo += 1
        local_cat[cat] += monto
        if monto >= UMBRAL_FRAUDE:
            local_alertas += 1

    # Sección crítica mínima: bloqueo atómico solo para consolidación local
    with lock_nodo:
        estado_compartido_nodo["total_monto"] += local_monto
        estado_compartido_nodo["conteo"] += local_conteo
        estado_compartido_nodo["alertas_fraude"] += local_alertas
        for cat in CATEGORIAS:
            estado_compartido_nodo["por_categoria"][cat] += local_cat[cat]


def nodo_procesamiento(
    nodo_id: int,
    cola_entrada: mp.Queue,
    cola_salida: mp.Queue,
    num_hilos: int,
) -> None:
    """
    Representa un nodo físico/lógico aislado (Nivel Macro).
    Recibe mensajes del Orquestador, lanza hilos locales (Nivel Micro) y devuelve
    el resultado parcial mediante paso de mensajes.
    """
    fragmento = cola_entrada.get()  # Recepción por paso de mensajes (Scatter)
    estado_nodo = crear_estado_vacio()
    lock_nodo = threading.Lock()

    total_items = len(fragmento)
    tam_bloque = (total_items + num_hilos - 1) // num_hilos
    hilos: List[threading.Thread] = []

    for h in range(num_hilos):
        inicio = h * tam_bloque
        fin = min(inicio + tam_bloque, total_items)
        if inicio >= fin:
            break
        t = threading.Thread(
            target=_worker_hilo,
            args=(fragmento[inicio:fin], estado_nodo, lock_nodo),
            name=f"Nodo-{nodo_id}-Hilo-{h}",
        )
        hilos.append(t)
        t.start()

    for t in hilos:
        t.join()

    # Envío de resultados parciales al Orquestador (Reduce)
    cola_salida.put((nodo_id, estado_nodo))


# ==============================================================================
# ORQUESTADOR MACRO (SCATTER - REDUCE): Escenarios 2 y 3
# ==============================================================================
def ejecutar_orquestador_paralelo(
    dataset: List[Tuple[int, str, float]],
    num_nodos: int,
    num_hilos_por_nodo: int,
) -> Dict[str, Any]:
    colas_entrada = [mp.Queue() for _ in range(num_nodos)]
    cola_salida = mp.Queue()

    # 1. Inicialización de nodos trabajadores
    procesos: List[mp.Process] = []
    for nodo_id in range(num_nodos):
        p = mp.Process(
            target=nodo_procesamiento,
            args=(nodo_id, colas_entrada[nodo_id], cola_salida, num_hilos_por_nodo),
        )
        procesos.append(p)
        p.start()

    # 2. Fase SCATTER: Particionamiento y envío por paso de mensajes
    total = len(dataset)
    tam_particion = (total + num_nodos - 1) // num_nodos
    for nodo_id in range(num_nodos):
        inicio = nodo_id * tam_particion
        fin = min(inicio + tam_particion, total)
        colas_entrada[nodo_id].put(dataset[inicio:fin])

    # 3. Fase REDUCE: Recepción y consolidación global en el Orquestador
    resultado_global = crear_estado_vacio()
    for _ in range(num_nodos):
        _, parcial_nodo = cola_salida.get()
        combinar_metricas(resultado_global, parcial_nodo)

    for p in procesos:
        p.join()

    resultado_global["total_monto"] = round(resultado_global["total_monto"], 2)
    resultado_global["por_categoria"] = {
        k: round(v, 2) for k, v in resultado_global["por_categoria"].items()
    }
    return resultado_global


# ==============================================================================
# BENCHMARKING Y VALIDACIÓN DE CONSISTENCIA
# ==============================================================================
def ejecutar_benchmark() -> None:
    nucleos_fisicos = mp.cpu_count()
    nodos_distribuido = min(2, nucleos_fisicos)
    nodos_hibrido = max(2, nucleos_fisicos // 2)
    hilos_hibrido = 4

    print(f"Generando dataset de {NUM_TRANSACCIONES:,} transacciones...")
    dataset = generar_dataset(NUM_TRANSACCIONES)
    print(f"Núcleos lógicos detectados: {nucleos_fisicos}\n")

    # 1. Secuencial puro
    t0 = time.perf_counter()
    res_sec = ejecutar_secuencial(dataset)
    t_sec = time.perf_counter() - t0

    # 2. Distribuido básico (N nodos, 1 hilo por nodo)
    t0 = time.perf_counter()
    res_dist = ejecutar_orquestador_paralelo(
        dataset, num_nodos=nodos_distribuido, num_hilos_por_nodo=1
    )
    t_dist = time.perf_counter() - t0

    # 3. Híbrido óptimo (N nodos x M hilos con Locks)
    t0 = time.perf_counter()
    res_hib = ejecutar_orquestador_paralelo(
        dataset, num_nodos=nodos_hibrido, num_hilos_por_nodo=hilos_hibrido
    )
    t_hib = time.perf_counter() - t0

    # Validación de consistencia (Correctness)
    assert res_sec["conteo"] == res_dist["conteo"] == res_hib["conteo"], "Error en conteo"
    assert res_sec["alertas_fraude"] == res_dist["alertas_fraude"] == res_hib["alertas_fraude"], "Error en alertas"
    assert abs(res_sec["total_monto"] - res_hib["total_monto"]) < 0.05, "Error en suma total"

    print("=== VALIDACIÓN DE CONSISTENCIA (CORRECTNESS) EXITOSA ===")
    print(f"Transacciones procesadas : {res_hib['conteo']:,}")
    print(f"Monto total acumulado    : ${res_hib['total_monto']:,.2f}")
    print(f"Alertas de fraude (>=9.5k): {res_hib['alertas_fraude']:,}\n")

    print("=== MATRIZ DE RENDIMIENTO (BENCHMARKING) ===")
    print(f"{'Escenario':<38} | {'Configuración':<18} | {'Tiempo (s)':<10} | {'Speedup':<8}")
    print("-" * 84)
    print(f"{'1. Ejecución secuencial pura':<38} | {'1 proc / 1 hilo':<18} | {t_sec:<10.4f} | {'1.00x':<8}")
    print(f"{'2. Ejecución distribuida básica':<38} | {f'{nodos_distribuido} nodos / 1 hilo':<18} | {t_dist:<10.4f} | {t_sec/t_dist:<7.2f}x")
    print(f"{'3. Ejecución híbrida óptima':<38} | {f'{nodos_hibrido} nodos / {hilos_hibrido} hilos':<18} | {t_hib:<10.4f} | {t_sec/t_hib:<7.2f}x")


if __name__ == "__main__":
    ejecutar_benchmark()
