package com.evolutiongaming.skafka.consumer

import cats.effect.unsafe.IORuntime
import cats.effect.{Clock, IO, Ref, Resource}
import com.evolutiongaming.catshelper.MeasureDuration
import com.evolutiongaming.skafka.{Topic, TopicPartition}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import scala.concurrent.duration.FiniteDuration

class ConsumerWithSyncDecodeSpec extends AnyWordSpec with Matchers {

  private implicit val runtime: IORuntime                   = IORuntime.global
  private implicit val measureDuration: MeasureDuration[IO] = MeasureDuration.fromClock[IO](Clock[IO])

  private val config = ConsumerConfig.Default.copy(autoCommit = false)

  "Consumer.withSyncDecode" should {

    "create a consumer with FromBytes[Try, _]" in {
      Consumer.withSyncDecode[IO, String, Unit](config).use(_ => IO.unit).unsafeRunSync()
    }

    "expose the metrics of the Kafka client while the consumer is in use" in {
      val events = for {
        events <- Ref.of[IO, List[String]](List.empty)
        _      <- Consumer
          .withSyncDecode[IO, String, Unit](config, metricsOf(events))
          .use(_ => events.update(_ :+ "use"))
        events <- events.get
      } yield events

      events.unsafeRunSync() shouldEqual List("expose", "use", "release")
    }
  }

  private def metricsOf(events: Ref[IO, List[String]]): ConsumerMetrics[IO] = new ConsumerMetrics[IO] {

    def call(name: String, topic: Topic, latency: FiniteDuration, success: Boolean): IO[Unit] = IO.unit

    def poll(topic: Topic, bytes: Int, records: Int, age: Option[FiniteDuration]): IO[Unit] = IO.unit

    def count(name: String, topic: Topic): IO[Unit] = IO.unit

    def rebalance(name: String, topicPartition: TopicPartition): IO[Unit] = IO.unit

    def topics(latency: FiniteDuration): IO[Unit] = IO.unit

    override private[consumer] def exposeJavaMetrics[K, V](consumer: Consumer[IO, K, V]): Resource[IO, Unit] = {
      Resource.make(events.update(_ :+ "expose"))(_ => events.update(_ :+ "release"))
    }
  }
}
