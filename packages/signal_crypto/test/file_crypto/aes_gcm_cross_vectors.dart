// Cross-implementation vectors for attachment AES-256-GCM.
//
// Each row is what the Dart path (`AesGcmEncryptionService` without a native
// cipher, i.e. `AesGcm.with256bits`) produces for a deterministic plaintext:
// aes_gcm_cross_vectors_test.dart re-derives every row from that code. The
// native ciphers carry the same table and must match it byte for byte:
//   android/app/src/test/kotlin/com/arx/pro/filecipher/CrossVectors.kt
//   ios/RunnerTests/FileCipher/CrossVectors.swift
//
// Inputs come from SplitMix64 so all three languages can rebuild them without
// shipping the files: vector i uses seed 1000 + i for the key (32 bytes),
// 2000 + i for the IV (12 bytes) and 3000 + i for the plaintext, each the
// generator's 64-bit outputs in little-endian order, truncated to length.
// Sizes straddle the native 256 KiB chunk.
import 'dart:typed_data';

const int kNativeChunk = 256 * 1024;

class CrossVector {
  const CrossVector(this.size, this.tagHex, this.ciphertextSha256Hex, {this.large = false});

  final int size;
  final String tagHex;
  final String ciphertextSha256Hex;

  /// 60 MiB: checked only when AES_GCM_LARGE_VECTORS=1 (the Dart path needs ~8 s and ~0.5 GB for it).
  final bool large;
}

const List<CrossVector> kCrossVectors = <CrossVector>[
  CrossVector(0, '55945dc3e73ca00a9b9745e084a8e518', 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'),
  CrossVector(1, '5e27411070a5d881af842ea9264dee41', '4d4d75d742863ab9656f3d5f76dff8589c3922e95a24ea6812157ffe4aaa3b6b'),
  CrossVector(15, '63ace052a298d0dbe859e192d07613fc', '08efe43de4fca0baaa238247fafd821b6ea2486ebdd3440308d8abfe385173b9'),
  CrossVector(16, '29d3001021859a5c4c48e54f7b9565b8', '249fb80fc24e3926d8920754c36efdec2084b095b83f3f8d59e3229bb7e2e10c'),
  CrossVector(17, 'c57320b1710e1ec63194239e355222a2', 'e9dbbf2d2f8f5d35fd0dd8c32b97c6b354a927886b6be2e93c9efad7d83f3313'),
  CrossVector(kNativeChunk - 1, '1c09ae7d394495c8e76410bd423920eb', '7b9946507f4dca65ac7eecdb50b7eda250399336b4666b64c30268e47e201117'),
  CrossVector(kNativeChunk, 'f1925525be450c0f000269913904b86a', 'b088c02a0a756bac976065fd2bd6f3f998cd609150503a466c9c05a17d3efa1c'),
  CrossVector(kNativeChunk + 1, '63f7c465f013f4a36a8b6ee15b0f0e5c', '6a83482eceb3aa8a23ec1aef221dd18b4f604fb173f550e383af737ffacf6932'),
  CrossVector(2 * kNativeChunk - 1, '9791a55f3bb4d4994f0c44ae30e92670', 'b913f2025fd8e5a146edb8ac858fbfc20ecaf92d86858fe5d13ab4bb0a942e45'),
  CrossVector(2 * kNativeChunk + 1, 'f082aa124cee702d957a13b970c3f10f', '7e56047b62e2d5b5057057fbae0487a0e1736eb1a3d266987c0b978b7fed1d73'),
  CrossVector(1024 * 1024, 'b7e421610033008f87d4c8deae3940cf', '80958996157fafc730298a9fb2d7959c34d640c975ab5cecdb194717dc39f714'),
  CrossVector(
    60 * 1024 * 1024 + 7,
    'fd4a861fcf05d11ee8721ecf911d1dd6',
    '25afe18c73def0ee33d63b81895cb5e94a4e9fcdda6e1d41c9711d42d2402418',
    large: true,
  ),
];

int keySeed(int index) => 1000 + index;
int ivSeed(int index) => 2000 + index;
int plaintextSeed(int index) => 3000 + index;

/// SplitMix64 outputs from [seed], little-endian, truncated to [length] bytes.
Uint8List deterministicBytes(int seed, int length) {
  final Uint8List out = Uint8List(length);
  final ByteData word = ByteData(8);
  int state = seed;
  for (int offset = 0; offset < length; offset += 8) {
    state += 0x9E3779B97F4A7C15;
    int z = state;
    z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9;
    z = (z ^ (z >>> 27)) * 0x94D049BB133111EB;
    z = z ^ (z >>> 31);
    word.setInt64(0, z, Endian.little);
    final int take = length - offset < 8 ? length - offset : 8;
    for (int i = 0; i < take; i++) {
      out[offset + i] = word.getUint8(i);
    }
  }
  return out;
}

String toHex(List<int> bytes) => bytes.map((int b) => b.toRadixString(16).padLeft(2, '0')).join();
