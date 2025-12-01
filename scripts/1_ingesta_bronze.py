import os
import pandas as pd
import re

# --- CONFIGURACIÓN ---
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PATH_RAW = os.path.join(BASE_DIR, "raw")
PATH_BRONZE = os.path.join(BASE_DIR, "bronze", "clientes")

# Aseguramos que exista la carpeta destino
os.makedirs(PATH_BRONZE, exist_ok=True)

# --- 1. FUNCIÓN PARA LEER CSV ---
def procesar_csv():
    archivo = os.path.join(PATH_RAW, "clientes_info.csv")
    if os.path.exists(archivo):
        print(f"Procesando CSV: {archivo}")
        df = pd.read_csv(archivo)
        # Agregamos columna de origen para trazabilidad
        df['source_file'] = 'clientes_info.csv'
        return df
    else:
        print("CSV no encontrado.")
        return pd.DataFrame()

# --- 2. FUNCIÓN PARA LEER TXT (Formato raro) ---
def procesar_txt():
    # Según tu archivo: "1, APP, XMOR34, 2025-01-06"
    archivo = os.path.join(PATH_RAW, "clientes_extra.txt")
    if os.path.exists(archivo):
        print(f"Procesando TXT: {archivo}")
        # Definimos nombres de columnas porque el TXT no parece tener header claro en todas las líneas
        cols = ["codigo_cliente", "canal_registro", "codigo_promo", "fecha_registro"]
        df = pd.read_csv(archivo, header=None, names=cols)
        df['source_file'] = 'clientes_extra.txt'
        return df
    return pd.DataFrame()

# --- 3. FUNCIÓN PARA PARSEAR SQL (Manual) ---
def procesar_sql():
    # Tu SQL tiene INSERT INTO clientes VALUES (1, 'Felipe', ...);
    archivo = os.path.join(PATH_RAW, "clientes.sql")
    data = []
    if os.path.exists(archivo):
        print(f"Procesando SQL: {archivo}")
        with open(archivo, 'r', encoding='utf-8') as f:
            for line in f:
                if "INSERT INTO" in line:
                    # Extraer lo que está entre paréntesis: (1, 'Felipe', ...)
                    match = re.search(r"VALUES\s*\((.*)\);", line)
                    if match:
                        content = match.group(1)
                        # Truco sucio: usar eval para convertir string "1, 'Texto'" a tupla
                        # (Funciona bien si los datos son limpios como en tu tarea)
                        row = eval(f"[{content}]") 
                        data.append(row)
        
        # Asumiendo columnas basadas en tu snippet SQL
        cols = ["codigo_cliente", "nombre", "apellido", "comuna", "rut", "fecha_nacimiento", "religion"]
        df = pd.DataFrame(data, columns=cols)
        df['source_file'] = 'clientes.sql'
        return df
    return pd.DataFrame()

# --- ORQUESTACIÓN ---
def main():
    print(">>> INICIANDO INGESTA A BRONZE...")
    
    df_csv = procesar_csv()
    df_txt = procesar_txt()
    df_sql = procesar_sql()
    
    # NOTA: Como los esquemas son diferentes (el CSV tiene datos de compra, el SQL datos personales),
    # para 'ingestar' en Bronze, lo ideal es guardarlos tal cual. 
    # Pero para cumplir "ingestar 500 registros", vamos a guardar cada uno en Bronze.
    
    # Guardamos CSV en Bronze
    df_csv.to_parquet(os.path.join(PATH_BRONZE, "info_compras.parquet"), index=False)
    
    # Guardamos TXT en Bronze
    df_txt.to_parquet(os.path.join(PATH_BRONZE, "info_extra.parquet"), index=False)
    
    # Guardamos SQL en Bronze
    df_sql.to_parquet(os.path.join(PATH_BRONZE, "info_demografica.parquet"), index=False)
    
    total_registros = len(df_csv) + len(df_txt) + len(df_sql)
    print(f"\n>>> ÉXITO. Total registros ingestados: {total_registros}")
    print(f">>> Datos guardados en: {PATH_BRONZE}")

if __name__ == "__main__":
    main()