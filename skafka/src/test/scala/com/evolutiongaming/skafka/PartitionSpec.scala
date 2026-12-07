package com.evolutiongaming.skafka

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.util.{Success, Try}

class PartitionSpec extends AnyFunSuite with Matchers {

  test("of accepts values from min to max") {
    Partition.of[Try](0) shouldEqual Success(Partition.min)
    Partition.of[Try](42).map(_.value) shouldEqual Success(42)
    Partition.of[Try](Int.MaxValue) shouldEqual Success(Partition.max)
  }

  test("of fails for a negative value") {
    Partition.of[Try](-1).failed.get shouldBe a[SkafkaError]
    Partition.of[Try](Int.MinValue).failed.get shouldBe a[SkafkaError]
  }

  test("unsafe throws for a negative value") {
    a[SkafkaError] should be thrownBy Partition.unsafe(-1)
  }
}
