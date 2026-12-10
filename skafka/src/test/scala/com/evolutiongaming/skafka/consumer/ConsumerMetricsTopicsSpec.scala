package com.evolutiongaming.skafka.consumer

import cats.arrow.FunctionK
import cats.effect.{IO, Ref}
import com.evolutiongaming.skafka.IOSuite.*
import com.evolutiongaming.skafka.{Topic, TopicPartition}
import org.apache.kafka.clients.consumer.MockConsumer
import org.apache.kafka.common.TopicPartition as TopicPartitionJ
import org.scalatest.funsuite.AsyncFunSuite
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters.*

class ConsumerMetricsTopicsSpec extends AsyncFunSuite with Matchers {
  import ConsumerMetricsTopicsSpec.*

  test("withMetrics1 reports the assigned topics of the consumer made by fromConsumerJ1") {
    reportedTopics { consumer => consumer }.map { _ shouldEqual AssignedTopics }.run()
  }

  test("withMetrics1 reports the assigned topics of any other consumer") {
    reportedTopics { consumer => consumer.mapK(FunctionK.id, FunctionK.id) }.map { _ shouldEqual AssignedTopics }.run()
  }
}

object ConsumerMetricsTopicsSpec {

  private val AssignedTopics: Set[Topic] = Set("topic-a", "topic-b")

  private val AssignedPartitions = List(
    new TopicPartitionJ("topic-a", 0),
    new TopicPartitionJ("topic-a", 1),
    new TopicPartitionJ("topic-b", 0)
  )

  /** Topics that `withMetrics1` counts for `wakeup`, which counts once per assigned topic.
    */
  private def reportedTopics(
    wrap: Consumer[IO, String, String] => Consumer[IO, String, String]
  ): IO[Set[Topic]] = {
    val consumerJ = new MockConsumer[String, String]("earliest")
    consumerJ.assign(AssignedPartitions.asJava)
    val consumer = Consumer.fromConsumerJ1[IO, String, String](IO(consumerJ))
    for {
      counted <- Ref.of[IO, List[(String, Topic)]](Nil)
      _       <- consumer.use { consumer =>
        wrap(consumer).withMetrics1[Throwable](new CountingMetrics(counted)).wakeup
      }
      counted <- counted.get
    } yield counted.collect { case ("wakeup", topic) => topic }.toSet
  }

  private final class CountingMetrics(counted: Ref[IO, List[(String, Topic)]]) extends ConsumerMetrics[IO] {

    def call(name: String, topic: Topic, latency: FiniteDuration, success: Boolean): IO[Unit] = IO.unit

    def poll(topic: Topic, bytes: Int, records: Int, age: Option[FiniteDuration]): IO[Unit] = IO.unit

    def count(name: String, topic: Topic): IO[Unit] = counted.update { (name, topic) :: _ }

    def rebalance(name: String, topicPartition: TopicPartition): IO[Unit] = IO.unit

    def topics(latency: FiniteDuration): IO[Unit] = IO.unit
  }

}
