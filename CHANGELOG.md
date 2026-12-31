# Changelog

## 4.2.1 - 2026-12-31

- Fixed replies being cut short or crashing when they arrived across multiple socket reads.

## 4.2.0 - 2026-05-16

- Export `valkyrie.Msg` as a convenience alias for `bath.Msg(mug.Socket)`.

## 4.1.1 - 2026-04-26

- Fixed a bug causing `:` characters in passwords to force `NoAuth` (thanks [@jtdowney](https://github.com/jtdowney)!).

## 4.1.0 - 2025-12-31

- Added the new `valkyrie/pipeline` API.

## 4.0.0 - 2025-08-15

- Update `lpop` and `rpop` to return string arrays. Previously they would error if a
  count higher than 1 was provided.

## 3.0.0 - 2025-06-29

- Update `mug` and add support for IPv6 connections.

## 2.0.0 - 2025-06-22

- Add named pool support.

## 1.0.1 - 2025-06-22

- Remove extraneous dependency on [Lifeguard](https://github.com/Pevensie/lifeguard)

## 1.0.0 - 2025-06-22

Initial release of Valkyrie, the lightweight, performant Redis-compatible client for
the Gleam programming language. See the [README](https://github.com/Pevensie/valkyrie)
for more information.
