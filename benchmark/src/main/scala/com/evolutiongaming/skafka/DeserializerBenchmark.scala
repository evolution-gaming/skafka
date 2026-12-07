package com.evolutiongaming.skafka

import cats.effect.IO
import cats.effect.unsafe.IORuntime
import com.evolutiongaming.skafka.Converters.*
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.serialization.Deserializer
import org.openjdk.jmh.annotations.*
import org.openjdk.jmh.infra.Blackhole

import java.nio.ByteBuffer
import java.util.concurrent.TimeUnit
import scala.util.Try

/** Cost of the Java deserializers that skafka gives to the Kafka client for the built-in [[FromBytes]], which the
  * client calls for the key and the value of every polled record.
  *
  * Each deserializer is called the way the client calls it: `deserialize(topic, headers, ByteBuffer)`, with the buffer
  * of one record. `io*` decode in `IO`, as `Consumer.of` does in a typical consumer, `try*` in `Try`, as
  * `Consumer.withSyncDecode` does.
  *
  * To run: {{{sbt "benchmark/Jmh/run com.evolutiongaming.skafka.DeserializerBenchmark"}}}
  */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(1)
@Warmup(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
class DeserializerBenchmark {

  private implicit val runtime: IORuntime = IORuntime.global

  private val ioUnit: Deserializer[Unit]     = FromBytes.unitFromBytes[IO].asJava
  private val ioString: Deserializer[String] = FromBytes.stringFromBytes[IO].asJava
  private val ioBytes: Deserializer[Bytes]   = FromBytes.bytesFromBytes[IO].asJava

  private val tryUnit: Deserializer[Unit]     = FromBytes.unitFromBytes[Try].asJava
  private val tryString: Deserializer[String] = FromBytes.stringFromBytes[Try].asJava
  private val tryBytes: Deserializer[Bytes]   = FromBytes.bytesFromBytes[Try].asJava

  private val headers = new RecordHeaders()
  private val key     = ByteBuffer.wrap(Array.fill[Byte](36)('k'.toByte))
  private val value   = ByteBuffer.wrap(Array.fill[Byte](1024)(1))

  @Benchmark
  def ioUnitValue(hole: Blackhole): Unit = {
    hole.consume(ioUnit.deserialize("topic", headers, value.duplicate()))
  }

  @Benchmark
  def tryUnitValue(hole: Blackhole): Unit = {
    hole.consume(tryUnit.deserialize("topic", headers, value.duplicate()))
  }

  @Benchmark
  def ioStringKey(hole: Blackhole): Unit = {
    hole.consume(ioString.deserialize("topic", headers, key.duplicate()))
  }

  @Benchmark
  def tryStringKey(hole: Blackhole): Unit = {
    hole.consume(tryString.deserialize("topic", headers, key.duplicate()))
  }

  @Benchmark
  def ioBytesValue(hole: Blackhole): Unit = {
    hole.consume(ioBytes.deserialize("topic", headers, value.duplicate()))
  }

  @Benchmark
  def tryBytesValue(hole: Blackhole): Unit = {
    hole.consume(tryBytes.deserialize("topic", headers, value.duplicate()))
  }
}
