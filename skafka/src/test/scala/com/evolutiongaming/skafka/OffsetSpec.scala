package com.evolutiongaming.skafka

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.util.{Success, Try}

class OffsetSpec extends AnyFunSuite with Matchers {

  test("of accepts values from min to max") {
    Offset.of[Try](0L) shouldEqual Success(Offset.min)
    Offset.of[Try](42L).map(_.value) shouldEqual Success(42L)
    Offset.of[Try](Long.MaxValue) shouldEqual Success(Offset.max)
  }

  test("of fails for a negative value") {
    Offset.of[Try](-1L).failed.get shouldBe a[SkafkaError]
    Offset.of[Try](Long.MinValue).failed.get shouldBe a[SkafkaError]
  }

  test("unsafe throws for a negative value") {
    a[SkafkaError] should be thrownBy Offset.unsafe(-1L)
  }
}
