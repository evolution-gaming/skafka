package com.evolutiongaming.skafka

import cats.~>
import com.evolutiongaming.skafka.Converters.*
import org.apache.kafka.common.header.internals.RecordHeaders
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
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

    "keep the constant of unitFromBytes" in {
      val fromBytes = FromBytes.unitFromBytes[Try].mapK(tryToEither)

      fromBytes shouldBe a[FromBytes.Const[Either[Throwable, *], Unit] @unchecked]
      fromBytes(bytes, "topic") shouldEqual Right(())
    }

    "keep the synchronous decoder of stringFromBytes" in {
      val fromBytes = FromBytes.stringFromBytes[Try].mapK(tryToEither)

      fromBytes shouldBe a[FromBytes.Unsafe[Either[Throwable, *], String] @unchecked]
      fromBytes(bytes, "topic") shouldEqual Right("value")
    }
  }
}
