import 'dart:async';
import 'dart:convert';
import 'dart:io' show zlib;
import 'dart:isolate';
import 'dart:math';
import 'dart:typed_data';

import 'package:signal_crypto/src/protocol/gzip/gzip_platform_io.dart' as io;
import 'package:signal_crypto/src/protocol/gzip/gzip_platform_web.dart' as web;
import 'package:signal_crypto/src/protocol/gzip/unpack_limit.dart';
import 'package:test/test.dart';

/// PRD-279F §4.2 — a browser client compresses with the web arm and a native
/// client decompresses with the io arm, and the other way round, so the two
/// arms must interoperate on the wire. The web arm is pure Dart, so the VM runs
/// it directly. Every assertion compares DECODED content, never compressed
/// bytes: two valid deflate encoders may emit different streams.
///
/// The web arm wraps archive 4.0.7's inflater, which on its own:
/// - accepts non-gzip input;
/// - never checks the CRC;
/// - loops forever on an incomplete Huffman code;
/// - throws `RangeError` on truncation.
/// The wrapper fails closed on each, with the `FormatException` `dart:io`
/// throws. The "corrupt input" group pins that, against fixtures from two
/// oracles that are neither arm: the system `gzip` and zlib.
///
/// Proven to fail (docs/conventions/testing.md Core Rule 5). Each removal below
/// turns the named case red:
/// - the output cap: "an incomplete Huffman code";
/// - the trailer check: "a corrupted CRC" and "a corrupted ISIZE";
/// - the header CRC or reserved-flag check: the matching header case;
/// - the signature check: "bytes that are not gzip" and "a real zlib stream".
///   Later checks would still reject those inputs, but for another reason, and
///   the tests assert the reason;
/// - the first-block type or stored-length check: the matching block case;
/// - the exact-consumption check: "bytes after the member";
/// - the plausibility bound: "an implausible declared size", and the size limit
///   on its own: "a declared size over the limit";
/// - the RangeError mapping: "a truncated stream";
/// - web-arm encoding changed to raw deflate (`raw: true`): every
///   io-decodes-web case.
void main() {
  /// Produced out of band by the system gzip, not by either arm:
  /// `printf '%s' '{"type":"text","body":"héllo 🌍 ARX","n":[1,2,3]}' | gzip -n -c | xxd -p`
  const String systemGzipHex =
      '1f8b0800000000000003ab562aa92c4855b2522a49ad2851d2514aca4fa904f2320eafccc9c957f830bfa757c13128022891a764156da863a4631c5b0b001f61a21d34000000';
  const String systemGzipPlain = '{"type":"text","body":"héllo 🌍 ARX","n":[1,2,3]}';

  Uint8List hex(String s) => Uint8List.fromList(<int>[for (int i = 0; i < s.length; i += 2) int.parse(s.substring(i, i + 2), radix: 16)]);
  Uint8List utf8Bytes(String s) => Uint8List.fromList(utf8.encode(s));

  final Random rng = Random(279);
  final Map<String, Uint8List> payloads = <String, Uint8List>{
    'empty': Uint8List(0),
    'short text': utf8Bytes('hello'),
    'unicode JSON': utf8Bytes(systemGzipPlain),
    'a 64 KiB compressible JSON body': utf8Bytes(
      jsonEncode(<String, Object>{
        'items': <Map<String, Object>>[
          for (int i = 0; i < 1800; i++) <String, Object>{'id': i, 'text': 'message body $i'},
        ],
      }),
    ),
    '32 KiB of incompressible bytes': Uint8List.fromList(<int>[for (int i = 0; i < 32 * 1024; i++) rng.nextInt(256)]),
  };

  group('gzip arms interoperate', () {
    payloads.forEach((String name, Uint8List input) {
      test('$name: io compresses, web decompresses', () {
        expect(web.gzipDecodeBytes(io.gzipEncodeBytes(input)), input);
      });
      test('$name: web compresses, io decompresses', () {
        expect(io.gzipDecodeBytes(web.gzipEncodeBytes(input)), input);
      });
      test('$name: each arm round-trips its own output', () {
        expect(io.gzipDecodeBytes(io.gzipEncodeBytes(input)), input);
        expect(web.gzipDecodeBytes(web.gzipEncodeBytes(input)), input);
      });
    });

    test("both arms read the system gzip's output — an oracle that is neither arm", () {
      expect(utf8.decode(io.gzipDecodeBytes(hex(systemGzipHex))), systemGzipPlain);
      expect(utf8.decode(web.gzipDecodeBytes(hex(systemGzipHex))), systemGzipPlain);
    });

    test('the web arm compresses (a pass-through encoder would also round-trip)', () {
      final Uint8List input = payloads['a 64 KiB compressible JSON body']!;
      expect(web.gzipEncodeBytes(input).length, lessThan(input.length ~/ 4));
      expect(web.gzipEncodeBytes(input).sublist(0, 2), <int>[0x1f, 0x8b], reason: 'a gzip member, not raw deflate');
    });
  });

  group('corrupt input is rejected, not silently accepted', () {
    test('an incomplete Huffman code is rejected by both arms — archive alone loops forever and runs out of memory', () async {
      // A valid header, then a dynamic block whose literal/length code set is
      // incomplete: archive 4.0.7 reads a literal while consuming no bits.
      // Found by fuzzing in review; dart:io rejects it at once.
      const String hangHex = '1f8b08000000000000030580010900000080b2d9bf940c00000000000000000000';
      expect(() => io.gzipDecodeBytes(hex(hangHex)), throwsA(isA<FormatException>()));
      // On a spawned isolate: if the loop ever comes back, this fails in 3 s
      // instead of hanging the package job.
      // (A regressed loop grows about 400 MB/s; the limit also bounds that.)
      final Object? webOutcome = await _bounded(_HostileRun.decode, hex(hangHex), limit: const Duration(seconds: 3));
      expect(webOutcome, 'FormatException');
    });

    test(
      'any corruption of a web-arm stream decodes to the original or fails with FormatException — never an Error, never a hang',
      () async {
        // Deterministic: archive's encoder is pure Dart, and the flips are
        // seeded. On a spawned isolate, bounded, for the same reason as above.
        final Uint8List plain = payloads['a 64 KiB compressible JSON body']!;
        final Object? outcome = await _bounded(
          _HostileRun.bitFlipProperty,
          plain,
          limit: const Duration(seconds: 5), // normally well under 1 s
        );
        expect(outcome, isA<int>().having((int r) => r, 'rejected mutants', greaterThan(300)), reason: '$outcome');
      },
    );

    test('a corrupted CRC is rejected by both arms', () {
      final Uint8List corrupt = Uint8List.fromList(hex(systemGzipHex));
      corrupt[corrupt.length - 8] ^= 0xff; // first byte of the CRC-32 trailer
      expect(() => io.gzipDecodeBytes(corrupt), throwsA(isA<FormatException>()));
      expect(() => web.gzipDecodeBytes(corrupt), throwsA(isA<FormatException>()));
    });

    test('a corrupted ISIZE with an intact CRC is rejected by both arms', () {
      final Uint8List corrupt = Uint8List.fromList(hex(systemGzipHex));
      corrupt[corrupt.length - 4] ^= 0x01; // lowest byte of ISIZE; the CRC-32 is untouched
      expect(() => io.gzipDecodeBytes(corrupt), throwsA(isA<FormatException>()));
      expect(() => web.gzipDecodeBytes(corrupt), throwsA(isA<FormatException>()));
    });

    test('an implausible declared size is rejected by both arms, before the web arm inflates anything', () {
      final Uint8List lying = Uint8List.fromList(hex(systemGzipHex));
      ByteData.sublistView(lying, lying.length - 4).setUint32(0, 0x7fffffff, Endian.little);
      expect(() => io.gzipDecodeBytes(lying), throwsA(isA<FormatException>()));
      expect(
        () => web.gzipDecodeBytes(lying),
        throwsA(isA<FormatException>().having((FormatException e) => e.message, 'message', contains('implausible'))),
      );
    });

    test('a declared size over the limit is rejected before inflating, even within the 1032x ratio', () {
      // A valid first block (final, stored, 2000 bytes) keeps the earlier checks out of the way.
      final BytesBuilder member = BytesBuilder()
        ..add(<int>[0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 3])
        ..add(<int>[0x01, 0xd0, 0x07, 0x2f, 0xf8])
        ..add(Uint8List(2000));
      final Uint8List trailer = Uint8List(8);
      ByteData.sublistView(trailer).setUint32(4, kMaxUnpackedBytes + 1, Endian.little);
      member.add(trailer);
      final Uint8List overLimit = member.toBytes();
      expect(overLimit.length * 1032, greaterThan(kMaxUnpackedBytes + 1), reason: 'the ratio bound must NOT be what rejects it');
      expect(() => io.gzipDecodeBytes(overLimit), throwsA(isA<FormatException>()));
      expect(() => web.gzipDecodeBytes(overLimit), throwsA(isA<UnpackedTooLargeException>()));
    });

    group('the header, checked as zlib checks it (fixtures built and verified with zlib, not by either arm)', () {
      // FHCRC | FNAME | FCOMMENT: name "name.json", comment "a comment", body '{"type":"text"}'.
      const String headerCrcOk =
          '1f8b081a0000000000036e616d652e6a736f6e006120636f6d6d656e7400774dab562aa92c4855b2522a49ad2851aa0500e18a0f7c0f000000';
      const String headerCrcBad =
          '1f8b081a0000000000036e616d652e6a736f6e006120636f6d6d656e7400884dab562aa92c4855b2522a49ad2851aa0500e18a0f7c0f000000';
      // The system-gzip fixture with only FLG bit 5 (reserved) set — no FHCRC,
      // so nothing but the reserved-flag check can reject it.
      const String reservedFlag =
          '1f8b0820000000000003ab562aa92c4855b2522a49ad2851d2514aca4fa904f2320eafccc9c957f830bfa757c13128022891a764156da863a4631c5b0b001f61a21d34000000';

      test('a header with FNAME, FCOMMENT and a matching FHCRC decodes on both arms', () {
        expect(utf8.decode(io.gzipDecodeBytes(hex(headerCrcOk))), '{"type":"text"}');
        expect(utf8.decode(web.gzipDecodeBytes(hex(headerCrcOk))), '{"type":"text"}');
      });

      test('a header CRC mismatch is rejected by both arms', () {
        expect(() => io.gzipDecodeBytes(hex(headerCrcBad)), throwsA(isA<FormatException>()));
        expect(() => web.gzipDecodeBytes(hex(headerCrcBad)), throwsA(isA<FormatException>()));
      });

      test('a reserved header flag is rejected by both arms', () {
        expect(() => io.gzipDecodeBytes(hex(reservedFlag)), throwsA(isA<FormatException>()));
        expect(() => web.gzipDecodeBytes(hex(reservedFlag)), throwsA(isA<FormatException>()));
      });
    });

    test('the web arm rejects a truncated stream with a FormatException, not an Error', () {
      // `dart:io` returns the decoded PREFIX of a truncated stream without
      // error — native behaviour this seam leaves as it is, so only the web arm
      // is asserted. Its archive decoder runs off the end with a RangeError,
      // which the arm turns into the FormatException callers expect.
      for (final Uint8List compressed in <Uint8List>[
        io.gzipEncodeBytes(payloads['a 64 KiB compressible JSON body']!),
        web.gzipEncodeBytes(payloads['a 64 KiB compressible JSON body']!),
      ]) {
        for (final int cut in <int>[1, 8, 20, 200]) {
          expect(
            () => web.gzipDecodeBytes(Uint8List.sublistView(compressed, 0, compressed.length - cut)),
            throwsA(isA<FormatException>()),
            reason: '$cut bytes cut',
          );
        }
      }
    });

    test('a real zlib stream: dart:io accepts it, the web arm rejects it (archive alone would fall back to zlib)', () {
      // Produced out of band by zlib, not by either arm:
      // python3 -c "import zlib; print(zlib.compress(b'{\"type\":\"text\",\"body\":\"h\\xc3\\xa9llo\"}').hex())"
      final Uint8List zlibStream = hex('789cab562aa92c4855b2522a49ad2851d2514aca4fa904f2320eafccc9c957aa0500a8d00af9');
      expect(utf8.decode(io.gzipDecodeBytes(zlibStream)), '{"type":"text","body":"héllo"}', reason: 'the documented native leniency');
      expect(() => web.gzipDecodeBytes(zlibStream), throwsA(_rejectedAs('not a gzip')));
    });

    group('invalid deflate blocks, which archive stops on silently and reports success (fixtures verified against zlib)', () {
      test('a reserved block type (BTYPE 11) with a zero trailer — archive alone returns empty output', () {
        final Uint8List reservedType = hex('1f8b0800000000000003070000000000000000');
        expect(() => io.gzipDecodeBytes(reservedType), throwsA(isA<FormatException>()));
        expect(() => web.gzipDecodeBytes(reservedType), throwsA(isA<FormatException>()));
      });

      test('a stored block whose LEN is not the complement of NLEN, with a trailer that matches the empty output', () {
        // archive compares the lengths but returns silently, and skips the
        // comparison when LEN is 0. Its empty output then matches the zero
        // trailer, so only the stored-length check stands between it and success.
        for (final String stored in <String>[
          '1f8b080000000000000301050000000000000000000000', // LEN 5, NLEN 0
          '1f8b080000000000000301000000000000000000000000', // LEN 0, NLEN 0 (must be 0xffff)
        ]) {
          expect(() => io.gzipDecodeBytes(hex(stored)), throwsA(isA<FormatException>()), reason: stored);
          expect(() => web.gzipDecodeBytes(hex(stored)), throwsA(isA<FormatException>()), reason: stored);
        }
      });

      test('an invalid block after valid data, with a trailer matching that data, is rejected by the web arm', () {
        // A stored "hello", then a reserved-type block archive stops on
        // silently, then bytes the inflater never reaches, then a trailer that
        // is correct for "hello". Only the exact-consumption check sees it.
        final Uint8List stopped = hex('1f8b0800000000000003000500faff68656c6c6f070000000086a6103605000000');
        expect(() => io.gzipDecodeBytes(stopped), throwsA(isA<FormatException>()));
        expect(() => web.gzipDecodeBytes(stopped), throwsA(isA<FormatException>()));
      });

      test('bytes after the member are rejected by the web arm (the stream must be consumed exactly)', () {
        // The member followed by a second copy of its own trailer: the last 8
        // bytes are a VALID trailer, so only the consumption check rejects it.
        final Uint8List trailing = hex('1f8b0800000000000003ab562aa92c4855b2522a49ad2851aa0500e18a0f7c0f000000e18a0f7c0f000000');
        expect(() => web.gzipDecodeBytes(trailing), throwsA(isA<FormatException>()));
        expect(utf8.decode(web.gzipDecodeBytes(Uint8List.sublistView(trailing, 0, trailing.length - 8))), '{"type":"text"}');
      });
    });

    test('what follows the member is not unpacked by the web arm, whatever it is', () {
      final Uint8List member = hex(systemGzipHex);
      for (final List<int> behind in <List<int>>[zlib.encode(Uint8List(200000)), member]) {
        final Uint8List input = Uint8List.fromList(<int>[...member, ...behind, ...member.sublist(member.length - 8)]);
        expect(() => web.gzipDecodeBytes(input), throwsA(_rejectedAs('does not end')));
      }
    });

    test('bytes that are not gzip are rejected by both arms — including ones long enough to pass the length check', () {
      for (final Uint8List notGzip in <Uint8List>[
        Uint8List.fromList(<int>[0, 1, 2, 3, 4]),
        Uint8List(18),
        Uint8List(64),
      ]) {
        expect(() => io.gzipDecodeBytes(notGzip), throwsA(isA<FormatException>()), reason: '${notGzip.length} bytes');
        // The reason is asserted too: without the signature check, later
        // checks reject these for other reasons — this pins the signature check.
        expect(() => web.gzipDecodeBytes(notGzip), throwsA(_rejectedAs('not a gzip')), reason: '${notGzip.length} bytes');
      }
    });
  });
}

/// What [_bounded] runs on its spawned isolate — an operation id plus plain
/// data, dispatched to a top-level function there, so the message needs no
/// closure semantics at all.
enum _HostileRun { decode, bitFlipProperty }

/// Runs [run] over [input] on a spawned isolate and returns its result, or
/// fails the test if it has not finished within [limit] — killing the isolate
/// first.
///
/// A test `Timeout` cannot interrupt a synchronous loop: a decoder that spins
/// blocks the event loop the timer needs. Here the spin happens on another
/// isolate, so this isolate's timer fires, and `Isolate.immediate` stops the
/// spinning one before it can exhaust memory.
Future<Object?> _bounded(_HostileRun run, Uint8List input, {Duration limit = const Duration(seconds: 10)}) async {
  final ReceivePort port = ReceivePort();
  final Isolate isolate = await Isolate.spawn(_runBounded, (port.sendPort, run, input));
  try {
    return await port.first.timeout(limit);
  } on TimeoutException {
    isolate.kill(priority: Isolate.immediate);
    fail('did not finish within $limit — the decoder is looping');
  } finally {
    port.close();
  }
}

void _runBounded((SendPort, _HostileRun, Uint8List) message) {
  Object? result;
  try {
    result = switch (message.$2) {
      _HostileRun.decode => _decodeOutcome(message.$3),
      _HostileRun.bitFlipProperty => _bitFlipProperty(message.$3),
    };
  } on Object catch (error) {
    result = 'threw ${error.runtimeType}: $error';
  }
  message.$1.send(result);
}

/// `'FormatException'` when the web arm rejects [input], `'decoded'` otherwise.
String _decodeOutcome(Uint8List input) {
  try {
    web.gzipDecodeBytes(input);
    return 'decoded';
  } on FormatException {
    return 'FormatException';
  }
}

/// 400 seeded bit-flip mutants of the web arm's compression of [plain]: the
/// number rejected with [FormatException], or a description of a mutant that
/// decoded to something other than [plain].
Object _bitFlipProperty(Uint8List plain) {
  final Uint8List clean = web.gzipEncodeBytes(plain);
  final Random flips = Random(2556);
  int rejected = 0;
  for (int i = 0; i < 400; i++) {
    final Uint8List mutant = Uint8List.fromList(clean);
    final int flipCount = 1 + flips.nextInt(3);
    for (int f = 0; f < flipCount; f++) {
      mutant[10 + flips.nextInt(clean.length - 18)] ^= 1 << flips.nextInt(8);
    }
    try {
      final Uint8List decoded = web.gzipDecodeBytes(mutant);
      if (decoded.length != plain.length || Iterable<int>.generate(plain.length).any((int k) => decoded[k] != plain[k])) {
        return 'mutant $i decoded to something else';
      }
    } on FormatException {
      rejected++;
    }
  }
  return rejected;
}

Matcher _rejectedAs(String reason) => isA<FormatException>().having((FormatException e) => e.message, 'message', contains(reason));
