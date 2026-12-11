package com.evolutiongaming.skafka

import cats.implicits.*
import cats.{Applicative, Functor, ~>}
import com.evolutiongaming.catshelper.FromTry

import java.nio.charset.StandardCharsets.UTF_8

trait FromBytes[F[_], A] {

  def apply(bytes: Bytes, topic: Topic): F[A]
}

object FromBytes {

  def apply[F[_], A](implicit F: FromBytes[F, A]): FromBytes[F, A] = F

  /** Ignores the record bytes. When converted with `asJava`, the resulting deserializer does not copy them out of the
    * Kafka buffer, this holds through `map` and `mapK`, but not through other wrappers.
    */
  def const[F[_], A](a: F[A]): FromBytes[F, A] = new Const(() => a)

  def const[F[_]: Applicative, A](a: A): FromBytes[F, A] = const(a.pure[F])

  implicit def functorFromBytes[F[_]: Functor]: Functor[FromBytes[F, *]] = new Functor[FromBytes[F, *]] {

    def map[A, B](fa: FromBytes[F, A])(f: A => B): FromBytes[F, B] = fa match {
      case const: Const[F, A] @unchecked => new Const(() => const.run().map(f))
      case _                             =>
        new FromBytes[F, B] {

          def apply(bytes: Bytes, topic: Topic): F[B] = fa(bytes, topic).map(f)
        }
    }
  }

  implicit def stringFromBytes[F[_]: FromTry]: FromBytes[F, String] = { (a: Bytes, _: Topic) =>
    FromTry[F].unsafe { new String(a, UTF_8) }
  }

  implicit def bytesFromBytes[F[_]: Applicative]: FromBytes[F, Bytes] = (a: Bytes, _: Topic) => a.pure[F]

  implicit def unitFromBytes[F[_]: Applicative]: FromBytes[F, Unit] = const(().pure[F])

  // `() => F` keeps the behaviour of `map` and `mapK` for any `F`
  private[skafka] final class Const[F[_], A](val run: () => F[A]) extends FromBytes[F, A] {

    def apply(bytes: Bytes, topic: Topic): F[A] = run()
  }

  implicit class FromBytesOps[F[_], A](val self: FromBytes[F, A]) extends AnyVal {

    def mapK[G[_]](f: F ~> G): FromBytes[G, A] = self match {
      case const: Const[F, A] @unchecked => new Const(() => f(const.run()))
      case _                             => (a: Bytes, topic: Topic) => f(self(a, topic))
    }
  }
}
