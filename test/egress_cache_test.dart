import 'package:forgottenlandapp_etl/src/egress_cache.dart';
import 'package:test/test.dart';

void main() {
  group('OncePerDay', () {
    test('runs once per Tibia day, then again after the day boundary', () {
      final OncePerDay guard = OncePerDay();
      expect(guard.shouldRun('2026-12-23'), isTrue);
      guard.markDone('2026-12-23');
      // Hourly reruns within the same Tibia day are skipped.
      expect(guard.shouldRun('2026-12-23'), isFalse);
      // Next Tibia day runs again.
      expect(guard.shouldRun('2026-12-24'), isTrue);
    });

    test('restart (new instance) runs again: guard is in-memory only', () {
      final OncePerDay beforeRestart = OncePerDay()..markDone('2026-12-23');
      expect(beforeRestart.shouldRun('2026-12-23'), isFalse);
      // The job behind the guard must be idempotent; the database row
      // stays the source of truth across restarts.
      expect(OncePerDay().shouldRun('2026-12-23'), isTrue);
    });
  });

  group('DatedCache', () {
    test('miss returns null so the caller reads the database row', () {
      final DatedCache<String> cache = DatedCache<String>();
      expect(cache.get('2026-12-23'), isNull);
      cache.put('2026-12-23', 'baseline', keepFrom: '2026-12-22');
      expect(cache.get('2026-12-23'), 'baseline');
    });

    test('put prunes entries older than keepFrom, keeping the boundary', () {
      final DatedCache<String> cache = DatedCache<String>();
      cache.put('2026-12-21', 'old', keepFrom: '2026-12-21');
      cache.put('2026-12-22', 'yesterday', keepFrom: '2026-12-22');
      cache.put('2026-12-23', 'today', keepFrom: '2026-12-22');
      expect(cache.get('2026-12-21'), isNull);
      expect(cache.get('2026-12-22'), 'yesterday');
      expect(cache.get('2026-12-23'), 'today');
    });
  });

  group('onlinePeriodWindow', () {
    test('preserves the existing [today-days, today-2] window', () {
      expect(onlinePeriodWindow('2027-01-05', 7),
          (start: '2026-12-29', end: '2027-01-03'));
      expect(onlinePeriodWindow('2027-01-05', 30),
          (start: '2026-12-06', end: '2027-01-03'));
      expect(onlinePeriodWindow('2027-01-05', 365),
          (start: '2026-01-05', end: '2027-01-03'));
    });

    test('crosses month, year and leap-day boundaries', () {
      expect(onlinePeriodWindow('2028-03-01', 7),
          (start: '2028-02-23', end: '2028-02-28'));
      expect(onlinePeriodWindow('2028-03-01', 365),
          (start: '2027-03-02', end: '2028-02-28'));
    });

    test('yesterday and today are outside every period window', () {
      for (final int days in <int>[7, 30, 365]) {
        expect(inOnlinePeriodWindow('2027-01-04', '2027-01-05', days), isFalse);
        expect(inOnlinePeriodWindow('2027-01-05', '2027-01-05', days), isFalse);
        expect(inOnlinePeriodWindow('2027-01-03', '2027-01-05', days), isTrue);
      }
      // Window start edge is included, one day before it is not.
      expect(inOnlinePeriodWindow('2026-12-29', '2027-01-05', 7), isTrue);
      expect(inOnlinePeriodWindow('2026-12-28', '2027-01-05', 7), isFalse);
      // A date inside the 365-day fetch can still be outside 7/30.
      expect(inOnlinePeriodWindow('2026-06-01', '2027-01-05', 365), isTrue);
      expect(inOnlinePeriodWindow('2026-06-01', '2027-01-05', 30), isFalse);
    });
  });
}
