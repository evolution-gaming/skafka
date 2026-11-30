package com.evolutiongaming.skafka.consumer

import com.evolutiongaming.skafka.Topic

/** Sizes of polled records of one topic, as reported to [[ConsumerMetrics.poll]].
  *
  * @param minTimestamp
  *   the oldest record timestamp in epoch millis, or `Long.MaxValue` if no record has a timestamp
  */
private[consumer] final case class PollStats(bytes: Int, records: Int, minTimestamp: Long) {

  def minTimestampOption: Option[Long] = if (minTimestamp == Long.MaxValue) None else Some(minTimestamp)

  def add(record: ConsumerRecord[?, ?]): PollStats = {
    val timestamp = record.timestampAndType.fold(Long.MaxValue) { _.timestamp.toEpochMilli }
    PollStats(
      bytes        = bytes + record.value.fold(0) { _.serializedSize },
      records      = records + 1,
      minTimestamp = minTimestamp min timestamp,
    )
  }

  def combine(other: PollStats): PollStats = {
    PollStats(
      bytes        = bytes + other.bytes,
      records      = records + other.records,
      minTimestamp = minTimestamp min other.minTimestamp,
    )
  }
}

private[consumer] object PollStats {

  val Empty: PollStats = PollStats(bytes = 0, records = 0, minTimestamp = Long.MaxValue)

  /** One pass over the records, without copying them into new collections.
    */
  def byTopic[K, V](records: ConsumerRecords[K, V]): Map[Topic, PollStats] = {
    records.values.foldLeft(Map.empty[Topic, PollStats]) {
      case (statsByTopic, (topicPartition, partitionRecords)) =>
        val partitionStats = partitionRecords.foldLeft(Empty) { _ add _ }
        statsByTopic.updatedWith(topicPartition.topic) { stats =>
          Some(stats.fold(partitionStats) { _ combine partitionStats })
        }
    }
  }
}
