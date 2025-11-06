# Pruebagvg

Repositorio de ejemplo con un job PySpark para eliminar objetos en S3 basados en un manifiesto.

## Script `delete_s3_objects.py`

El script `scripts/delete_s3_objects.py` lee un archivo (manifiesto) con la lista de objetos S3 que se deben eliminar y ejecuta las llamadas al API de S3 en paralelo desde un cluster EMR.

### Formato del manifiesto

- Una ruta S3 completa por línea (`s3://bucket/clave`), o
- Solo la clave del objeto, siempre que se proporcione `--default-bucket` al ejecutar el script.
- Se ignoran líneas en blanco o que comiencen con `#`.

### Ejecución como paso de EMR

1. Copia el script a un bucket accesible por tu cluster EMR, por ejemplo `s3://mi-bucket-codigo/jobs/delete_s3_objects.py`.
2. Sube el manifiesto a S3, por ejemplo `s3://mi-bucket-datos/manifiestos/eliminar.txt`.
3. Agrega un paso al cluster EMR (por consola o CLI) que invoque `spark-submit`. Ejemplo con AWS CLI:

   ```bash
   aws emr add-steps \
     --cluster-id j-ABCDEFGHIJKL \
     --steps Type=Spark,Name="Eliminar objetos",ActionOnFailure=CONTINUE,Args=[
       spark-submit,
       s3://mi-bucket-codigo/jobs/delete_s3_objects.py,
       --objects-file,s3://mi-bucket-datos/manifiestos/eliminar.txt,
       --default-bucket,mi-bucket-datos
     ]
   ```

4. Revisa los logs del paso para verificar el resumen de objetos eliminados/fallidos.

### Parámetros disponibles

- `--objects-file` (obligatorio): URI S3 del manifiesto.
- `--default-bucket`: Bucket a usar si el manifiesto contiene solo claves.
- `--dry-run`: Simula la ejecución sin eliminar objetos, útil para validar el manifiesto.
- `--verbose`: Aumenta la verbosidad del log en el driver.
