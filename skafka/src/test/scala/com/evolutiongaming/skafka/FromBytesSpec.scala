package com.evolutiongaming.skafka

import cats.effect.IO
import cats.effect.unsafe.IORuntime
import cats.implicits.*
import cats.arrow.FunctionK
import cats.~>
import com.evolutiongaming.skafka.Converters.*
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.utils.Utils
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.{Buffer, ByteBuffer}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicInteger
import scala.util.{Success, Try}

class FromBytesSpec extends AnyWordSpec with Matchers {

  private implicit val runtime: IORuntime = IORuntime.global

  private val bytes = "value".getBytes(UTF_8)

  "FromBytes.const" should {

    "run the effect for each record from every deserialize variant" in {
      val runs         = new AtomicInteger(0)
      val deserializer = FromBytes.const[IO, Int](IO.delay(runs.incrementAndGet())).asJava

      deserializer.deserialize("topic", bytes) shouldEqual 1
      deserializer.deserialize("topic", new RecordHeaders(), bytes) shouldEqual 2
      deserializer.deserialize("topic", new RecordHeaders(), ByteBuffer.wrap(bytes)) shouldEqual 3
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

    "not copy the record bytes in the ByteBuffer variant, also after map and mapK" in {
      an[IndexOutOfBoundsException] should be thrownBy Utils.toArray(unreadableBuffer())

      val fromBytes = FromBytes.const[Try, Unit](Success(()))
      List(fromBytes, fromBytes.map(identity), fromBytes.mapK(FunctionK.id[Try])).foreach { constant =>
        constant.asJava.deserialize("topic", new RecordHeaders(), unreadableBuffer()) shouldEqual (())
      }
    }
  }

  "FromBytes.unitFromBytes" should {

    "return unit without copying the record bytes" in {
      FromBytes.unitFromBytes[IO].asJava.deserialize("topic", new RecordHeaders(), unreadableBuffer()) shouldEqual (())
    }
  }

  /** An empty buffer with `limit` 1, so any copy of its 1 remaining byte fails. */
  private def unreadableBuffer(): ByteBuffer = {
    val buffer = ByteBuffer.allocate(0)
    val limit  = classOf[Buffer].getDeclaredField("limit")
    limit.setAccessible(true)
    limit.setInt(buffer, 1)
    buffer
  }
}
