package com.evolutiongaming.skafka.consumer

import cats.effect.IO
import cats.effect.unsafe.IORuntime
import org.apache.kafka.clients.consumer.{ConsumerRecords as ConsumerRecordsJ, MockConsumer}
import org.openjdk.jmh.annotations.*
import org.openjdk.jmh.infra.Blackhole

import java.time.Duration as DurationJ
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.*

/** Cost of the poll metrics that `withMetrics1` reports on every poll: bytes, records and the age of the oldest record
  * of each topic.
  *
  * Both benchmarks poll the same consumer, built by `Consumer.fromConsumerJ1` on a Java consumer that returns a
  * prepared result, with the records of [[RecordsConversionBenchmark]]. `poll` uses the consumer as it is,
  * `pollWithMetrics` wraps it in `withMetrics1` with metrics that do nothing, so the difference between the two is the
  * cost of the wrapper. One invocation runs `PollBatch` polls in one `IO`, so the handoff between the benchmark thread
  * and the pool is spread over them.
  *
  * To run: {{{sbt "benchmark/Jmh/run com.evolutiongaming.skafka.consumer.PollMetricsBenchmark"}}}
  */
@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.Throughput))
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(1)
@Warmup(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
class PollMetricsBenchmark {

  @Param(Array("1", "25", "500", "3000"))
  var recordsPerPoll: Int = 0

  @Param(Array("13"))
  var partitions: Int = 0

  private implicit val runtime: IORuntime = IORuntime.global

  // JMH drives state through mutable fields and lifecycle hooks, so `var` is required here.
  private var consumer: Consumer[IO, String, Unit]            = Consumer.empty[IO, String, Unit]
  private var consumerWithMetrics: Consumer[IO, String, Unit] = Consumer.empty[IO, String, Unit]
  private var release: IO[Unit]                               = IO.unit

  @Setup(Level.Trial)
  def setup(): Unit = {
    val recordsJ  = RecordsConversionBenchmark.recordsJ(recordsPerPoll, partitions)
    val consumerJ = new MockConsumer[String, Unit]("earliest") {
      override def poll(timeout: DurationJ): ConsumerRecordsJ[String, Unit] = recordsJ
    }
    consumerJ.assign(recordsJ.partitions())
    val (allocated, close) = Consumer.fromConsumerJ1[IO, String, Unit](IO(consumerJ)).allocated.unsafeRunSync()
    consumer            = allocated
    consumerWithMetrics = allocated.withMetrics1[Throwable](ConsumerMetrics.empty[IO])
    release             = close
  }

  @TearDown(Level.Trial)
  def tearDown(): Unit = release.unsafeRunSync()

  @Benchmark
  @OperationsPerInvocation(PollMetricsBenchmark.PollBatch)
  def poll(hole: Blackhole): Unit = {
    polls(consumer, hole)
  }

  @Benchmark
  @OperationsPerInvocation(PollMetricsBenchmark.PollBatch)
  def pollWithMetrics(hole: Blackhole): Unit = {
    polls(consumerWithMetrics, hole)
  }

  private def polls(consumer: Consumer[IO, String, Unit], hole: Blackhole): Unit = {
    consumer
      .poll(10.millis)
      .map { records => hole.consume(records) }
      .replicateA_(PollMetricsBenchmark.PollBatch)
      .unsafeRunSync()
  }
}

object PollMetricsBenchmark {

  final val PollBatch = 100
}
