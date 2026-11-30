package com.evolutiongaming.skafka.consumer

import cats.data.NonEmptyList as Nel
import com.evolutiongaming.skafka.*
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.time.Instant

class PollStatsSpec extends AnyWordSpec with Matchers {

  private def record(
    topic: Topic,
    partition: Int,
    timestamp: Option[Long],
    valueSize: Option[Int],
  ): ConsumerRecord[String, String] = ConsumerRecord(
    topicPartition   = TopicPartition(topic, Partition.unsafe(partition)),
    offset           = Offset.min,
    timestampAndType = timestamp.map { millis => TimestampAndType(Instant.ofEpochMilli(millis), TimestampType.create) },
    key              = None,
    value            = valueSize.map { size => WithSize("value", size) },
    headers          = Nil
  )

  "PollStats.byTopic" should {

    "sum bytes and records and take the oldest timestamp over all partitions of a topic" in {
      val records = ConsumerRecords(
        Map(
          TopicPartition("topic-a", Partition.unsafe(0)) -> Nel.of(
            record("topic-a", 0, Some(300L), Some(10)),
            record("topic-a", 0, None, None)
          ),
          TopicPartition("topic-a", Partition.unsafe(1)) -> Nel.of(record("topic-a", 1, Some(100L), Some(5))),
          TopicPartition("topic-b", Partition.unsafe(0)) -> Nel.of(record("topic-b", 0, None, Some(7)))
        )
      )

      val stats = PollStats.byTopic(records)

      stats.keySet shouldEqual Set("topic-a", "topic-b")
      stats("topic-a") shouldEqual PollStats(bytes = 15, records = 3, minTimestamp = 100L)
      stats("topic-a").minTimestampOption shouldEqual Some(100L)
      stats("topic-b") shouldEqual PollStats(bytes = 7, records = 1, minTimestamp = Long.MaxValue)
      stats("topic-b").minTimestampOption shouldEqual None
    }

    "return no topics for empty records" in {
      PollStats.byTopic(ConsumerRecords.empty[String, String]) shouldEqual Map.empty
    }
  }
}
