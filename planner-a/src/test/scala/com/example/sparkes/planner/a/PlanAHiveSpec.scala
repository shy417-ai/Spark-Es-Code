package com.example.sparkes.planner.a

import java.nio.file.Files
import java.sql.Timestamp
import java.util.UUID

import com.example.sparkes.model.ModuleStat
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

import scala.io.Source

class PlanAHiveSpec extends AnyFunSuite {
  test("Hive only exposes a draft after publication and keeps old releases readable") {
    val root = Files.createTempDirectory("planner-a-hive")
    System.setProperty("derby.system.home", root.resolve("derby").toString)
    val spark = SparkSession.builder().master("local[1]").appName(getClass.getSimpleName)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toUri.toString)
      .enableHiveSupport().getOrCreate()
    val database = s"planner_a_${UUID.randomUUID().toString.replace("-", "")}"
    try {
      spark.sql(s"CREATE DATABASE $database")
      spark.catalog.setCurrentDatabase(database)
      val ddlSource = Source.fromInputStream(getClass.getResourceAsStream("/module_index_rule.sql"), "UTF-8")
      val ddl = try ddlSource.mkString finally ddlSource.close()
      ddl.split(";").map(_.trim).filter(_.nonEmpty).foreach(spark.sql)
      val manager = new RuleVersionManager(spark, database)
      val now = Timestamp.valueOf("2026-09-04 00:00:00")
      val first = ModuleIndexPlannerA.planDraft(Seq(ModuleStat("first", 10L)), Seq.empty, now)
      manager.stage("v1", None, first)
      assert(spark.table("module_index_rule_a_current").count() == 0L)
      val published = manager.publish("v1")
      assert(published == Publication("v1", 1L))
      assert(manager.publish("v1") == published)
      assert(spark.table("module_index_rule_a_current").count() == 1L)
      val second = ModuleIndexPlannerA.planDraft(
        Seq(ModuleStat("first", 15L), ModuleStat("second", 20L)), manager.publishedRules(published), now
      )
      manager.stage("v2", Some("v1"), second)
      manager.stage("stale", Some("v1"), second)
      assert(manager.publish("v2") == Publication("v2", 2L))
      intercept[IllegalArgumentException] { manager.publish("stale") }
      assert(spark.table("module_index_rule_a_current").count() == 2L)
      assert(manager.publishedRules(published) == first)
    } finally {
      spark.catalog.setCurrentDatabase("default")
      spark.sql(s"DROP DATABASE IF EXISTS $database CASCADE")
      spark.stop()
    }
  }
}
