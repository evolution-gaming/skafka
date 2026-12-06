package com.evolutiongaming.skafka

import cats.effect.IO
import cats.effect.unsafe.IORuntime
import cats.implicits.*
import cats.~>
import com.evolutiongaming.skafka.Converters.*
import org.apache.kafka.common.header.internals.RecordHeaders
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicInteger
import scala.util.{Success, Try}

class FromBytesSpec extends AnyWordSpec with Matchers {

  private implicit val runtime: IORuntime = IORuntime.global

  private val bytes = "value".getBytes(UTF_8)

  "FromBytes.const" should {

    "run the effect for each record from every deserialize variant without reading the bytes" in {
      val runs         = new AtomicInteger(0)
      val deserializer = FromBytes.const[IO, Int](IO.delay(runs.incrementAndGet())).asJava
      val buffer       = ByteBuffer.wrap(bytes)

      deserializer.deserialize("topic", bytes) shouldEqual 1
      deserializer.deserialize("topic", new RecordHeaders(), bytes) shouldEqual 2
      deserializer.deserialize("topic", new RecordHeaders(), buffer) shouldEqual 3
      buffer.position() shouldEqual 0
    }

    "stay constant after map and mapK, which still run for each record" in {
      val runs     = new AtomicInteger(0)
      val counting = new (IO ~> IO) {
        def apply[A](io: IO[A]): IO[A] = IO.delay(runs.incrementAndGet()) *> io
      }
      val fromBytes = FromBytes.const[IO, Int](IO.pure(1)).map(_ + 1).mapK(counting)

      fromBytes shouldBe a[FromBytes.Const[IO, Int] @unchecked]
      val deserializer = fromBytes.asJava
      deserializer.deserialize("topic", new RecordHeaders(), ByteBuffer.wrap(bytes)) shouldEqual 2
      deserializer.deserialize("topic", new RecordHeaders(), ByteBuffer.wrap(bytes)) shouldEqual 2
      runs.get() shouldEqual 2
    }

    "run map and mapK for each record with a strict effect too" in {
      val runs     = new AtomicInteger(0)
      val counting = new (Try ~> Try) {
        def apply[A](value: Try[A]): Try[A] = {
          runs.incrementAndGet()
          value
        }
      }
      val fromBytes = FromBytes
        .const[Try, Int](Success(1))
        .map { number =>
          runs.incrementAndGet()
          number + 1
        }
        .mapK(counting)

      fromBytes shouldBe a[FromBytes.Const[Try, Int] @unchecked]
      val deserializer = fromBytes.asJava
      deserializer.deserialize("topic", new RecordHeaders(), ByteBuffer.wrap(bytes)) shouldEqual 2
      deserializer.deserialize("topic", new RecordHeaders(), ByteBuffer.wrap(bytes)) shouldEqual 2
      runs.get() shouldEqual 4
    }
  }

  "FromBytes.unitFromBytes" should {

    "return unit without reading the bytes" in {
      val buffer = ByteBuffer.wrap(bytes)

      FromBytes.unitFromBytes[IO].asJava.deserialize("topic", new RecordHeaders(), buffer) shouldEqual (())
      buffer.position() shouldEqual 0
    }
  }
}
