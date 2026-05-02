package examen_estructura

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object Examen {

  /** Ejercicio 1 */
  def ejercicio1(estudiantes: DataFrame)(implicit spark: SparkSession): DataFrame = {

    estudiantes.printSchema()

    val filtrados: DataFrame =
      estudiantes.filter(col("calificacion") > 8)

    val resultado: DataFrame =
      filtrados
        .select("nombre", "calificacion")
        .orderBy(desc("calificacion"))

    resultado
  }

  /** Ejercicio 2 */
  def ejercicio2(numeros: DataFrame)(implicit spark: SparkSession): DataFrame = {

    val parImpar = udf((numero: Int) => {
      if (numero % 2 == 0) "par" else "impar"
    })

    val resultado: DataFrame =
      numeros.withColumn("tipo", parImpar(col("numero")))

    resultado
  }

  /** Ejercicio 3 */
  def ejercicio3(estudiantes: DataFrame, calificaciones: DataFrame): DataFrame = {

    val joinDF: DataFrame =
      estudiantes.join(
        calificaciones,
        estudiantes("id") === calificaciones("id_estudiante")
      )

    val resultado: DataFrame =
      joinDF
        .groupBy("id", "nombre")
        .agg(avg("calificacion").alias("promedio"))

    resultado
  }

  /** Ejercicio 4 */
  def ejercicio4(palabras: List[String])(implicit spark: SparkSession): RDD[(String, Int)] = {

    val rdd: RDD[String] =
      spark.sparkContext.parallelize(palabras)

    val conteo: RDD[(String, Int)] =
      rdd
        .map((palabra: String) => (palabra, 1))
        .reduceByKey((a: Int, b: Int) => a + b)

    conteo
  }

  /** Ejercicio 5 */
  def ejercicio5(ventas: DataFrame)(implicit spark: SparkSession): DataFrame = {

    val conIngreso: DataFrame =
      ventas.withColumn("ingreso_total", col("cantidad") * col("precio_unitario"))

    val agrupado: DataFrame =
      conIngreso
        .groupBy("id_producto")
        .agg(sum("ingreso_total").alias("ingreso_total"))

    val resultado: DataFrame =
      agrupado.orderBy("id_producto")

    resultado
  }

}