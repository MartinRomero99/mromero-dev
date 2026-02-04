# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "cb6acfab-e5de-432d-83ce-618f3602e13a",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "a537c397-a007-4411-8d7b-5c495f7b599b",
# META       "known_lakehouses": [
# META         {
# META           "id": "cb6acfab-e5de-432d-83ce-618f3602e13a"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to your new notebook
# Type here in the cell editor to add code!


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import current_timestamp, lit

# 1. Ruta (Origen)
source_base_path = "abfss://a537c397-a007-4411-8d7b-5c495f7b599b@onelake.dfs.fabric.microsoft.com/8cc056e3-d3d4-462d-bdd9-b2ea8f3ef3a2/Files/proyecto/fuente/AdventureWorks"

# 2. Listar todas las carpetas (una por tabla)
folders = mssparkutils.fs.ls(source_base_path)

for f in folders:
    table_name = f.name.replace('/', '')
    print(f"Cargando tabla: {table_name}...")
    
    try:
        # Leer todos los parquet dentro de la carpeta de la tabla (incluyendo subcarpetas de fecha)
        # Usamos recursiveFileLookup para entrar en las carpetas AAAAMMDD
        df = spark.read.option("recursiveFileLookup", "true").parquet(f.path)
        
        # Agregar columnas de auditoría (Paso 9 del ejercicio)
        df = df.withColumn("ingestion_date_ts", current_timestamp()) \
               .withColumn("pl_run_id", lit(mssparkutils.runtime.context.get("pipelineRunId") if mssparkutils.runtime.context.get("pipelineRunId") else "manual_run"))
        
        # Guardar en la sección Tables de Bronze (Formato Delta)
        # Cambia 'lh_bronze' por el nombre EXACTO que le pusiste a tu lakehouse de destino si es diferente
        df.write.mode("overwrite").saveAsTable(table_name)
        
        print(f"Tabla {table_name} creada exitosamente en Bronze.")
    except Exception as e:
        print(f"Error al procesar {table_name}: {str(e)}")

print("\n--- ¡Proceso de Medallón (Landing -> Bronze) Finalizado! ---")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
