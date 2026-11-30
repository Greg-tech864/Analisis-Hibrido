# Análisis Híbrido de Transacciones (Scatter-Reduce + Multithreading)

Implementación de una arquitectura paralela híbrida para el procesamiento de millones de transacciones financieras.

## Arquitectura
- **Nivel Macro (Memoria Distribuida):** Orquestador basado en paso de mensajes (`multiprocessing.Queue`) con patrón *Scatter-Reduce*.
- **Nivel Micro (Memoria Compartida):** Procesamiento concurrente intra-nodo mediante `threading.Thread` y sincronización optimizada con `threading.Lock`.

## Requisitos y Ejecución
- Python 3.9 o superior (no requiere librerías externas).

```bash
git clone [https://github.com/tu-usuario/analisis-hibrido-transacciones.git](https://github.com/tu-usuario/analisis-hibrido-transacciones.git)
cd analisis-hibrido-transacciones
python analisis_hibrido.py
