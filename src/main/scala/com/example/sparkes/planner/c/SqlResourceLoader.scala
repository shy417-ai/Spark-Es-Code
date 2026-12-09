package com.example.sparkes.planner.c

import java.io.InputStream

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession

object SqlResourceLoader {
  private val DefaultResource = "/sql/module-index-planner-c.sql"

  def load(spark: SparkSession, uri: Option[String]): String = {
    val input = uri match {
      case Some(value) =>
        val path = new Path(value)
        path.getFileSystem(spark.sparkContext.hadoopConfiguration).open(path)
      case None =>
        Option(getClass.getResourceAsStream(DefaultResource)).getOrElse {
          throw new IllegalArgumentException(s"Bundled SQL resource is missing: $DefaultResource")
        }
    }
    val script = readUtf8(input)
    if (script.trim.isEmpty) throw new IllegalArgumentException("SQL planner script must not be empty")
    script
  }

  private def readUtf8(input: InputStream): String = {
    val source = scala.io.Source.fromInputStream(input, "UTF-8")
    try source.mkString
    finally source.close()
  }
}
