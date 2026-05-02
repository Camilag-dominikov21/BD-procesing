package examen_estructura

import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

class ExamenTest extends AnyFunSuite {

  implicit val spark: SparkSession = SparkSession.builder()
    .appName("ExamenTest")
    .master("local[*]")
    .getOrCreate()

  import spark.implicits._

  test("Ejercicio 1") {
    val estudiantes = Seq(
      ("Ana", 20, 9.5),
      ("Luis", 22, 7.0),
      ("Camila", 21, 8.5)
    ).toDF("nombre", "edad", "calificacion")

    Examen.ejercicio1(estudiantes).show()
  }

  test("Ejercicio 2") {
    val numeros = Seq(1, 2, 3, 4).toDF("numero")

    Examen.ejercicio2(numeros).show()
  }

  test("Ejercicio 3") {
    val estudiantes = Seq(
      (1, "Ana"),
      (2, "Luis"),
      (3, "Camila")
    ).toDF("id", "nombre")

    val calificaciones = Seq(
      (1, "Math", 9.0),
      (1, "Science", 10.0),
      (2, "Math", 7.0),
      (3, "Math", 8.5)
    ).toDF("id_estudiante", "asignatura", "calificacion")

    Examen.ejercicio3(estudiantes, calificaciones).show()
  }

  test("Ejercicio 4") {
    val palabras = List("hola", "mundo", "hola", "scala", "mundo")

    Examen.ejercicio4(palabras).collect().foreach(println)
  }
  test("Ejercicio 5") {

    val ventas = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("src/main/resources/ventas.csv")

    ventas.show()

    val resultado = Examen.ejercicio5(ventas)

    resultado.show()
  }

}