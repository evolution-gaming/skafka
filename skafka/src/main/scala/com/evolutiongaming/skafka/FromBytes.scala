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

  def const[F[_], A](a: F[A]): FromBytes[F, A] = (_: Bytes, _: Topic) => a

  def const[F[_]: Applicative, A](a: A): FromBytes[F, A] = new Const(a, a.pure[F])

  implicit def functorFromBytes[F[_]: Functor]: Functor[FromBytes[F, *]] = new Functor[FromBytes[F, *]] {

    def map[A, B](fa: FromBytes[F, A])(f: A => B): FromBytes[F, B] = new FromBytes[F, B] {

      def apply(bytes: Bytes, topic: Topic): F[B] = fa(bytes, topic).map(f)
    }
  }

  implicit def stringFromBytes[F[_]: FromTry]: FromBytes[F, String] = {
    new Unsafe[F, String]((a: Bytes, _: Topic) => new String(a, UTF_8), FromTry[F].unsafe(_))
  }

  implicit def bytesFromBytes[F[_]: Applicative]: FromBytes[F, Bytes] = {
    new Unsafe[F, Bytes]((a: Bytes, _: Topic) => a, _.pure[F])
  }

  implicit def unitFromBytes[F[_]: Applicative]: FromBytes[F, Unit] = const(())

  /** The same value for any input, known without running `F`.
    *
    * Lets the Java `Deserializer` made by `asJava` return `value` without copying the record bytes and without running
    * `F` for each record.
    */
  private[skafka] final class Const[F[_], A](val value: A, val fa: F[A]) extends FromBytes[F, A] {

    def apply(bytes: Bytes, topic: Topic): F[A] = fa
  }

  /** A synchronous function of the input, which may throw, lifted into `F` by `lift`.
    *
    * Lets the Java `Deserializer` made by `asJava` call `f` directly instead of running `F` for each record. An
    * exception thrown by `f` fails the poll in the same way as a failed `F` does.
    */
  private[skafka] final class Unsafe[F[_], A](val f: (Bytes, Topic) => A, lift: (=> A) => F[A])
      extends FromBytes[F, A] {

    def apply(bytes: Bytes, topic: Topic): F[A] = lift(f(bytes, topic))

    def mapK[G[_]](fg: F ~> G): Unsafe[G, A] = new Unsafe[G, A](f, a => fg(lift(a)))
  }

  implicit class FromBytesOps[F[_], A](val self: FromBytes[F, A]) extends AnyVal {

    def mapK[G[_]](f: F ~> G): FromBytes[G, A] = self match {
      case a: Const[F, A] @unchecked  => new Const(a.value, f(a.fa))
      case a: Unsafe[F, A] @unchecked => a.mapK(f)
      case _                          => (a: Bytes, topic: Topic) => f(self(a, topic))
    }
  }
}
