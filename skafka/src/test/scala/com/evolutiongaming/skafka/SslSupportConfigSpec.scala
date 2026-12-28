package com.evolutiongaming.skafka

import com.evolutiongaming.skafka.consumer.ConsumerConfig
import com.evolutiongaming.skafka.producer.ProducerConfig
import com.typesafe.config.ConfigFactory
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

class SslSupportConfigSpec extends AnyFunSuite with Matchers {

  private val config = ConfigFactory.parseString(
    """ssl.keystore.location = "keystore.jks"
      |ssl.keystore.key = "secret-key"
      |ssl.keystore.certificate.chain = "secret-chain"
      |ssl.keystore.password = "secret-1"
      |ssl.truststore.certificates = "secret-certificates"
      |ssl.truststore.password = "secret-2"
      |sasl.jaas.config = "secret-3"
      |""".stripMargin
  )

  test("toString hides what Kafka treats as a password, and keeps the rest") {
    SslSupportConfig(config).toString shouldEqual
      "SslSupportConfig(None,Some([hidden]),Some([hidden]),Some(keystore.jks),Some([hidden]),Some([hidden]),None,None,Some([hidden]),None)"
  }

  test("toString shows which secrets are not set") {
    SslSupportConfig.Default.toString shouldEqual
      "SslSupportConfig(None,None,None,None,None,None,None,None,None,None)"
  }

  test("bindings keep the secrets") {
    SslSupportConfig(config).bindings should contain allOf (
      "ssl.keystore.key"               -> "secret-key",
      "ssl.keystore.certificate.chain" -> "secret-chain",
      "ssl.keystore.password"          -> "secret-1",
      "ssl.truststore.certificates"    -> "secret-certificates",
      "ssl.truststore.password"        -> "secret-2",
    )
  }

  test("toString of the consumer and producer configs has no secret") {
    ConsumerConfig(config).toString should not include "secret-"
    ProducerConfig(config).toString should not include "secret-"
  }
}
