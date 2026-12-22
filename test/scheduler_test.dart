import 'package:forgottenlandapp_etl/src/scheduler.dart';
import 'package:test/test.dart';

void main() {
  test('online every 5, hourly jobs preserved', () {
    expect(dueJobs(DateTime.utc(2026, 12, 16, 12, 0)), contains('online'));
    expect(dueJobs(DateTime.utc(2026, 12, 16, 12, 50)),
        containsAll(<String>['exp-record', 'current-exp', 'online']));
    expect(dueJobs(DateTime.utc(2026, 12, 16, 12, 55)),
        containsAll(<String>['expgain+today', 'events']));
  });
  test('closed-period aggregates daily only, after server save', () {
    expect(dueJobs(DateTime.utc(2026, 12, 16, 12, 55)),
        isNot(contains('expgain+yesterday')));
    expect(
        dueJobs(DateTime.utc(2026, 12, 16, 9, 57)),
        containsAll(<String>[
          'expgain+yesterday',
          'expgain+last7days',
          'expgain+last30days',
          'expgain+last365days',
        ]));
    expect(dueJobs(DateTime.utc(2026, 12, 16, 13, 0)),
        isNot(contains('rookmaster')));
    expect(dueJobs(DateTime.utc(2026, 12, 16, 10, 2)), contains('rookmaster'));
    expect(dueJobs(DateTime.utc(2026, 12, 16, 10, 12)), contains('calendar'));
  });
}
