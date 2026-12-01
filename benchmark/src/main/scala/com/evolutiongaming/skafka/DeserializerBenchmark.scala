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

/** Cost of the Java deserializers that skafka gives to the Kafka client for the built-in [[FromBytes]], which the
  * client calls for the key and the value of every polled record.
  *
  * Each deserializer is called the way the client calls it: `deserialize(topic, headers, ByteBuffer)`, with the buffer
  * of one record. `F` is `IO`, as in a typical consumer. The key has 36 bytes, the value 1 KiB.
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

  private val unitDeserializer: Deserializer[Unit]     = FromBytes.unitFromBytes[IO].asJava
  private val stringDeserializer: Deserializer[String] = FromBytes.stringFromBytes[IO].asJava
  private val bytesDeserializer: Deserializer[Bytes]   = FromBytes.bytesFromBytes[IO].asJava

  private val headers = new RecordHeaders()
  private val key     = ByteBuffer.wrap(Array.fill[Byte](36)('k'.toByte))
  private val value   = ByteBuffer.wrap(Array.fill[Byte](1024)(1))

  @Benchmark
  def unitValue(hole: Blackhole): Unit = {
    hole.consume(unitDeserializer.deserialize("topic", headers, value.duplicate()))
  }

  @Benchmark
  def stringKey(hole: Blackhole): Unit = {
    hole.consume(stringDeserializer.deserialize("topic", headers, key.duplicate()))
  }

  @Benchmark
  def bytesValue(hole: Blackhole): Unit = {
    hole.consume(bytesDeserializer.deserialize("topic", headers, value.duplicate()))
  }
}
