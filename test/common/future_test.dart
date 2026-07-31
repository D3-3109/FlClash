import 'dart:async';

import 'package:fl_clash/common/future.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  group('FutureExt.withTimeout', () {
    test('returns the source value and cleans up once', () async {
      var cleanupCount = 0;

      final result = await Future.value(42).withTimeout(
        timeout: const Duration(milliseconds: 10),
        onLast: () => cleanupCount++,
      );
      await Future<void>.delayed(const Duration(milliseconds: 20));

      expect(result, 42);
      expect(cleanupCount, 1);
    });

    test('uses the fallback and cleans up once after timeout', () async {
      var cleanupCount = 0;
      final completer = Completer<int>();

      final result = await completer.future.withTimeout(
        timeout: const Duration(milliseconds: 10),
        onTimeout: () => 7,
        onLast: () => cleanupCount++,
      );

      expect(result, 7);
      expect(cleanupCount, 1);
    });
  });
}
