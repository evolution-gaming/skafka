package com.evolutiongaming.skafka.consumer

import com.evolutiongaming.skafka.Topic

/** Sizes of polled records of one topic, as reported to [[ConsumerMetrics.poll]].
  *
  * @param minTimestamp
  *   the oldest record timestamp in epoch millis, or `None` if no record has a timestamp
  */
private[consumer] final case class PollStats(bytes: Int, records: Int, minTimestamp: Option[Long]) {

  def add(record: ConsumerRecord[?, ?]): PollStats = {
    PollStats(
      bytes        = bytes + record.value.fold(0)(_.serializedSize),
      records      = records + 1,
      minTimestamp = record
        .timestampAndType
        .fold(minTimestamp)(timestampAndType => PollStats.older(minTimestamp, timestampAndType.timestamp.toEpochMilli)),
    )
  }

  def combine(other: PollStats): PollStats = {
    PollStats(
      bytes        = bytes + other.bytes,
      records      = records + other.records,
      minTimestamp = other.minTimestamp.fold(minTimestamp)(PollStats.older(minTimestamp, _)),
    )
  }
}

private[consumer] object PollStats {

  val Empty: PollStats = PollStats(bytes = 0, records = 0, minTimestamp = None)

  /** One pass over the records, without copying them into new collections.
    */
  def byTopic[K, V](records: ConsumerRecords[K, V]): Map[Topic, PollStats] = {
    records.values.foldLeft(Map.empty[Topic, PollStats]) {
      case (statsByTopic, (topicPartition, partitionRecords)) =>
        val partitionStats = partitionRecords.foldLeft(Empty)((stats, record) => stats.add(record))
        statsByTopic.updatedWith(topicPartition.topic)(stats =>
          Some(stats.fold(partitionStats)(_.combine(partitionStats)))
        )
    }
  }

  /** Keeps `minTimestamp` unless `timestamp` is older, so a new `Some` is allocated only when the minimum changes,
    * which is rare as timestamps grow with offsets.
    */
  private def older(minTimestamp: Option[Long], timestamp: Long): Option[Long] = {
    if (minTimestamp.exists(_ <= timestamp)) minTimestamp else Some(timestamp)
  }
}
