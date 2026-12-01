package com.evolutiongaming.skafka

import cats.~>
import com.evolutiongaming.skafka.Converters.*
import org.apache.kafka.common.header.internals.RecordHeaders
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicInteger
import scala.util.{Failure, Success, Try}

class FromBytesSpec extends AnyWordSpec with Matchers {

  private val bytes                                    = "value".getBytes(UTF_8)
  private val tryToEither: Try ~> Either[Throwable, *] = new (Try ~> Either[Throwable, *]) {
    def apply[A](value: Try[A]): Either[Throwable, A] = value.toEither
  }

  "FromBytes.asJava" should {

    "return the constant of unitFromBytes from every deserialize variant without reading the bytes" in {
      val deserializer = FromBytes.unitFromBytes[Try].asJava
      val buffer       = ByteBuffer.wrap(bytes)

      deserializer.deserialize("topic", bytes) shouldEqual (())
      deserializer.deserialize("topic", new RecordHeaders(), bytes) shouldEqual (())
      deserializer.deserialize("topic", new RecordHeaders(), buffer) shouldEqual (())
      buffer.position() shouldEqual 0
    }

    "decode strings with stringFromBytes" in {
      val deserializer = FromBytes.stringFromBytes[Try].asJava

      deserializer.deserialize("topic", bytes) shouldEqual "value"
      deserializer.deserialize("topic", new RecordHeaders(), ByteBuffer.wrap(bytes)) shouldEqual "value"
    }

    "throw the exception of a synchronous decoder" in {
      val error     = new RuntimeException("decode failed")
      val fromBytes = new FromBytes.Unsafe[Try, String]((_, _) => throw error, value => Try(value))

      the[RuntimeException] thrownBy fromBytes.asJava.deserialize("topic", bytes) shouldEqual error
    }

    "run F for custom decoders and throw its failure" in {
      val error     = new RuntimeException("decode failed")
      val fromBytes = new FromBytes[Try, Int] {
        def apply(bytes: Bytes, topic: Topic): Try[Int] =
          if (topic == "valid") Success(bytes.length) else Failure(error)
      }

      fromBytes.asJava.deserialize("valid", bytes) shouldEqual 5
      the[RuntimeException] thrownBy fromBytes.asJava.deserialize("invalid", bytes) shouldEqual error
    }
  }

  "FromBytes.mapK" should {

    "run the transformation for each record of unitFromBytes and stringFromBytes" in {
      val transformations      = new AtomicInteger(0)
      val counting: Try ~> Try = new (Try ~> Try) {
        def apply[A](value: Try[A]): Try[A] = {
          transformations.incrementAndGet()
          value
        }
      }

      FromBytes.unitFromBytes[Try].mapK(counting).asJava.deserialize("topic", bytes) shouldEqual (())
      FromBytes.stringFromBytes[Try].mapK(counting).asJava.deserialize("topic", bytes) shouldEqual "value"
      transformations.get() shouldEqual 2
    }

    "return the same values" in {
      FromBytes.unitFromBytes[Try].mapK(tryToEither).apply(bytes, "topic") shouldEqual Right(())
      FromBytes.stringFromBytes[Try].mapK(tryToEither).apply(bytes, "topic") shouldEqual Right("value")
    }
  }
}
