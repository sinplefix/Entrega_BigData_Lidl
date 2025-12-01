# 🛒 Proyecto Big Data - Lidl (Equipo A)

**Asignatura:** Big Data  
**Profesor:** Pablo Constancio

## 👥 Integrantes del Equipo
* **Natalia Cáceres**
* **Jean Rivera**
* **Renata Vargas**
* **Benjamín Pérez**

---

## 📌 Descripción
Este proyecto implementa una arquitectura de datos moderna (**Medallion Architecture**) para la ingesta, validación y limpieza de datos de ventas y clientes del supermercado Lidl. El objetivo es procesar fuentes de datos heterogéneas y prepararlas para análisis avanzado.

## 🏗️ Arquitectura
La solución se basa en un esquema por capas utilizando **Python** y **Apache Spark**:

1. **Capa Raw (Fuente):** Ingesta de archivos CSV, SQL y TXT desde repositorio externo.
2. **Capa Bronze (Ingesta):** Script en Python para validación de estructuras, estandarización básica y almacenamiento en formato **Parquet**.
3. **Capa Silver (Limpieza):** Procesamiento con Apache Spark para normalización de textos, manejo de nulos, estandarización de fechas y unificación de fuentes (Joins).

## 🛠️ Tecnologías Utilizadas
* **Lenguaje:** Python 3.10+
* **Procesamiento:** Apache Spark (PySpark)
* **Manipulación de Datos:** Pandas
* **Formato de Almacenamiento:** Parquet

## 📂 Estructura del Repositorio
```text
Proyecto_Lidl/
│
├── scripts/                  # Código fuente ETL
│   ├── 1_ingesta_bronze.py   # Ingesta Raw -> Bronze
│   └── 2_limpieza_silver.py  # Limpieza Bronze -> Silver (Spark)
│
├── bronze/                   # Datos crudos validados (Parquet)
├── silver/                   # Datos limpios y transformados (Parquet)
└── README.md                 # Documentación del proyecto

Ingesta de Datos (Capa Bronze)
Ejecutar el script de Python para leer las fuentes y generar los archivos base:
python scripts/1_ingesta_bronze.py

Limpieza y Transformación (Capa Silver)
Ejecutar el script de Spark para procesar los datos y aplicar reglas de negocio:

Bash

python scripts/2_limpieza_silver.py