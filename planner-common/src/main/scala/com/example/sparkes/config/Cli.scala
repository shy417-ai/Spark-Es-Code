package com.example.sparkes.config

object Cli {
  def parse(args: Array[String]): Map[String, String] = {
    if (args.length % 2 != 0) throw new IllegalArgumentException("Every option requires a value")

    args.grouped(2).foldLeft(Map.empty[String, String]) { case (parsed, Array(flag, rawValue)) =>
      if (!flag.startsWith("--") || flag.length == 2) throw new IllegalArgumentException(s"Invalid option: ${redact(flag, rawValue)}")
      val name = flag.drop(2)
      if (rawValue.startsWith("--")) throw new IllegalArgumentException(s"Missing value for --$name")
      if (rawValue.trim.isEmpty) throw new IllegalArgumentException(s"Missing value for --$name")
      if (parsed.contains(name)) throw new IllegalArgumentException(s"Duplicate option: --$name")
      parsed + (name -> rawValue)
    }
  }

  def value(name: String, parsed: Map[String, String], env: Map[String, String], default: String): String =
    parsed.getOrElse(name, env.getOrElse(environmentName(name), default))

  def optional(name: String, parsed: Map[String, String], env: Map[String, String]): Option[String] =
    parsed.get(name).orElse(env.get(environmentName(name))).map(_.trim).filter(_.nonEmpty)

  def boolean(name: String, parsed: Map[String, String], env: Map[String, String], default: Boolean): Boolean =
    value(name, parsed, env, default.toString).trim.toLowerCase match {
      case "true" => true
      case "false" => false
      case _ => throw new IllegalArgumentException(s"--$name must be true or false")
    }

  def environmentName(name: String): String = name.replace('-', '_').toUpperCase

  def table(name: String, raw: String): String = {
    val value = raw.trim
    if (!value.matches("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?"))
      throw new IllegalArgumentException(s"--$name must be a table or database.table identifier")
    value
  }

  def redact(name: String, value: String): String =
    if (Seq("password", "secret", "token").exists(name.toLowerCase.contains)) "[REDACTED]" else value
}
