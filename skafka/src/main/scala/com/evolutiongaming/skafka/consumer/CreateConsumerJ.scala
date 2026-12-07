package com.evolutiongaming.skafka.consumer

import cats.effect.Sync
import com.evolutiongaming.catshelper.ToTry
import com.evolutiongaming.skafka.Converters.*
import com.evolutiongaming.skafka.FromBytes
import org.apache.kafka.clients.consumer.{KafkaConsumer, Consumer as ConsumerJ}
import org.apache.kafka.common.serialization.Deserializer

object CreateConsumerJ {

  def apply[F[_]: Sync: ToTry, K, V](
    config: ConsumerConfig,
    fromBytesK: FromBytes[F, K],
    fromBytesV: FromBytes[F, V]
  ): F[ConsumerJ[K, V]] = {
    withDeserializers(config, fromBytesK.asJava, fromBytesV.asJava)
  }

  private[consumer] def withDeserializers[F[_]: Sync, K, V](
    config: ConsumerConfig,
    deserializerK: Deserializer[K],
    deserializerV: Deserializer[V]
  ): F[ConsumerJ[K, V]] = {
    Sync[F].blocking { new KafkaConsumer(config.properties, deserializerK, deserializerV) }
  }
}
