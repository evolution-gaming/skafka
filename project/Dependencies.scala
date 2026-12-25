import sbt.*

object Dependencies {

  val `config-tools`         = "com.evolutiongaming"    %% "config-tools"               % "1.0.5"
  val `future-helper`        = "com.evolutiongaming"    %% "future-helper"              % "1.0.7"
  val `cats-helper`          = "com.evolutiongaming"    %% "cats-helper"                % "3.13.2"
  val `testcontainers-kafka` = "com.dimafeng"           %% "testcontainers-scala-kafka" % "0.44.1"
  val `play-json-jsoniter`   = "com.evolution"          %% "play-json-jsoniter"         % "1.5.1"
  val `scala-java8-compat`   = "org.scala-lang.modules" %% "scala-java8-compat"         % "1.0.2"
  val `collection-compat`    = "org.scala-lang.modules" %% "scala-collection-compat"    % "2.14.0"
  val scalatest              = "org.scalatest"          %% "scalatest"                  % "3.2.20"
  val `kind-projector`       = "org.typelevel"           % "kind-projector"             % "0.13.4"
  val discipline             = "org.typelevel"          %% "discipline-scalatest"       % "2.3.0"

  object Kafka {
    private val version = "4.4.0"
    val clients         = "org.apache.kafka" % "kafka-clients" % version
  }

  val lz4    = "at.yawk.lz4"       % "lz4-java"    % "1.16.0"
  val snappy = "org.xerial.snappy" % "snappy-java" % "1.1.10.13"
  val zstd   = "com.github.luben"  % "zstd-jni"    % "1.5.7-29"

  object Jackson {
    private val version = "2.23.1"
    val core            = "com.fasterxml.jackson.core"     % "jackson-core"            % version
    val databind        = "com.fasterxml.jackson.core"     % "jackson-databind"        % version
    val jdk8            = "com.fasterxml.jackson.datatype" % "jackson-datatype-jdk8"   % version
    val jsr310          = "com.fasterxml.jackson.datatype" % "jackson-datatype-jsr310" % version
  }

  object Logback {
    private val version = "1.6.10"
    val core            = "ch.qos.logback" % "logback-core"    % version
    val classic         = "ch.qos.logback" % "logback-classic" % version
  }

  object Slf4j {
    private val version    = "2.0.20"
    val api                = "org.slf4j" % "slf4j-api"        % version
    val `log4j-over-slf4j` = "org.slf4j" % "log4j-over-slf4j" % version
  }

  object Cats {
    private val version = "2.13.0"
    val core            = "org.typelevel" %% "cats-core" % version
    val laws            = "org.typelevel" %% "cats-laws" % version
  }

  object CatsEffect {
    private val version = "3.7.1"
    val effect          = "org.typelevel" %% "cats-effect"         % version
    val effectStd       = "org.typelevel" %% "cats-effect-std"     % version
    val effectTestKit   = "org.typelevel" %% "cats-effect-testkit" % version
  }

  object Smetrics {
    private val version          = "3.1.0"
    val smetrics                 = "com.evolutiongaming" %% "smetrics"               % version
    val `smetrics-prometheus`    = "com.evolutiongaming" %% "smetrics-prometheus"    % version
    val `smetrics-prometheus-v1` = "com.evolutiongaming" %% "smetrics-prometheus-v1" % version
  }
}
