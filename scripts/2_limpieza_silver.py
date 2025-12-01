from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, lower, to_date, when, regexp_replace
import os
import sys
import pandas as pd # Importamos pandas para el guardado final

# ---------------------------------------------------------
# CONFIGURACIÓN A LA FUERZA (JAVA FIX)
# ---------------------------------------------------------
java_home_path = r"C:\Java\jdk-17.0.12"
os.environ['JAVA_HOME'] = java_home_path
os.environ['PATH'] = java_home_path + r"\bin;" + os.environ.get('PATH', '')

os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable
# ---------------------------------------------------------

# Rutas
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PATH_BRONZE_DEMO = os.path.join(BASE_DIR, "bronze", "clientes", "info_demografica.parquet")
PATH_BRONZE_COMPRA = os.path.join(BASE_DIR, "bronze", "clientes", "info_compras.parquet")
# OJO: Para pandas, la ruta silver debe ser el archivo completo, no la carpeta
PATH_SILVER_FOLDER = os.path.join(BASE_DIR, "silver", "clientes")
PATH_SILVER_FILE = os.path.join(PATH_SILVER_FOLDER, "clientes_silver.parquet")

def main():
    print(f">>> Forzando uso de Java en: {os.environ['JAVA_HOME']}")

    spark = SparkSession.builder \
        .appName("ProyectoLidl_Silver") \
        .master("local[*]") \
        .config("spark.ui.showConsoleProgress", "false") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("ERROR") # Menos ruido en consola
    print(">>> ¡Spark inició correctamente!")

    # 1. LECTURA
    print(">>> Leyendo capa Bronze...")
    try:
        df_demo = spark.read.parquet(PATH_BRONZE_DEMO)
        # Borramos 'source_file' para evitar duplicados en el join
        df_compra = spark.read.parquet(PATH_BRONZE_COMPRA).drop("source_file") 
    except Exception as e:
        print(f"Error leyendo Bronze: {e}")
        return

    # 2. TRANSFORMACIÓN (Spark puro)
    print(">>> Procesando con Spark (Joins y Limpieza)...")
    
    df_full = df_demo.join(df_compra, on="codigo_cliente", how="left")

    df_clean = df_full \
        .withColumn("nombre", trim(lower(col("nombre")))) \
        .withColumn("apellido", trim(lower(col("apellido")))) \
        .withColumn("comuna", trim(lower(col("comuna")))) \
        .withColumn("tipo_alimentacion", trim(lower(col("tipo_alimentacion")))) \
        .withColumn("fecha_nacimiento", to_date(col("fecha_nacimiento"), "yyyy-MM-dd")) \
        .dropDuplicates(["rut"])

    df_clean = df_clean.withColumn("promedio_compras", 
                                   when(col("promedio_compras").isNull(), 0)
                                   .otherwise(col("promedio_compras")))

    # 3. GUARDADO (Truco: Usar Pandas para evitar error de winutils.exe)
    print(">>> Convirtiendo a formato final...")
    
    # Convertimos el DataFrame de Spark a Pandas (seguro para < 1 millón de filas)
    df_pandas_final = df_clean.toPandas()
    
    # Nos aseguramos que la carpeta exista
    if not os.path.exists(PATH_SILVER_FOLDER):
        os.makedirs(PATH_SILVER_FOLDER)
        
    print(f">>> Guardando en Silver: {PATH_SILVER_FILE}")
    
    # Guardamos usando el motor de Pandas (que no necesita Hadoop/winutils)
    df_pandas_final.to_parquet(PATH_SILVER_FILE, index=False)
        
    print(">>> ¡PROCESO FINALIZADO CON ÉXITO! ✅")
    print(f">>> Total registros limpios: {len(df_pandas_final)}")
    
    # Muestra final
    print("\n--- MUESTRA (Top 5) ---")
    print(df_pandas_final[["codigo_cliente", "nombre", "apellido", "promedio_compras"]].head(5))
    
    spark.stop()

if __name__ == "__main__":
    main()