package com.evolutiongaming.skafka

import com.evolutiongaming.config.ConfigHelper.ConfigOps
import com.evolutiongaming.skafka.ConfigHelpers.*
import com.typesafe.config.{ConfigException, ConfigObject, ConfigValue}
import org.apache.kafka.common.config.types.Password

import scala.runtime.ScalaRunTime
import scala.util.{Failure, Success, Try}

/** `toString` hides the credentials, so that logging a config does not leak them; [[asString]] has them. */
sealed trait JaasConfig {
  def asString(): String
}

object JaasConfig {

  private val emptyPath = "\"\""

  final case class Plain(entry: String) extends JaasConfig {
    override def asString(): String = entry

    override def toString: String = s"Plain(${Password.HIDDEN})"
  }

  final case class Structured(loginModuleClass: Class[?], controlFlag: String, options: Map[String, String])
      extends JaasConfig {

    override def asString(): String = s"${loginModuleClass.getName} $controlFlag ${optionsAsString()}"

    private def optionsAsString(): String =
      options
        .map { case (key, value) => s"$key='$value'" }
        .mkString("", " ", ";")

    override def toString: String =
      ScalaRunTime._toString(copy(options = options.map { case (key, _) => key -> Password.HIDDEN }))
  }

  case object Structured {
    def fromConfig(obj: ConfigObject): Option[Structured] = {
      val config = obj.toConfig
      for {
        loginModuleClass <- config.getOpt[Class[?]]("login-module-class")
        controlFlag      <- config.getOpt[String]("control-flag")
        options          <- config.getOpt[Map[String, String]]("options")
      } yield new Structured(loginModuleClass, controlFlag, options)
    }
  }

  def fromConfig(config: ConfigValue): JaasConfig = {

    val value = config.atPath(emptyPath)

    def getPlain: Option[Plain] = Try(value.getString(emptyPath)) match {
      case Failure(_: ConfigException.WrongType) => None
      case Failure(exception)                    => throw exception
      case Success(string)                       => Some(Plain(string))
    }

    def getStructured: Option[Structured] = Try(value.getObject(emptyPath)) match {
      case Failure(_: ConfigException.WrongType) => None
      case Failure(exception)                    => throw exception
      case Success(obj)                          => Structured.fromConfig(obj)
    }

    getPlain.orElse(getStructured) match {
      case Some(value) => value
      case None        =>
        throw new ConfigException.BadValue(
          value.origin(),
          emptyPath,
          "Unexpected format of JAAS. Should be string or object"
        )
    }
  }
}
