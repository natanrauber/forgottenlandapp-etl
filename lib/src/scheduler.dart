import 'dart:async';

/// Internal scheduler (cost quick win: replaces the separate Cron
/// Scheduler Railway service). Single-replica assumption: enable only
/// via ENABLE_INTERNAL_SCHEDULER=true and only while the old Cron
/// Scheduler service is stopped, otherwise jobs run twice.
///
/// Schedule (UTC):
/// - every 5 min: online
/// - :50 hourly: exp-record, current-exp
/// - :55 hourly: expgain+today, events
/// - daily 09:57 UTC (after server save 10:00 Germany = 08/09 UTC and
///   after the 09:50 snapshot): expgain yesterday/last7/30/365
/// - daily 10:02 UTC: rookmaster
/// - daily 10:07 UTC: bazaar cache
/// - daily 10:12 UTC: event calendar cache
List<String> dueJobs(DateTime utc) {
  final List<String> jobs = <String>[];
  if (utc.minute % 5 == 0) jobs.add('online');
  if (utc.minute == 50) jobs.addAll(<String>['exp-record', 'current-exp']);
  if (utc.minute == 55) jobs.addAll(<String>['expgain+today', 'events']);
  if (utc.hour == 9 && utc.minute == 57) {
    jobs.addAll(<String>[
      'expgain+yesterday',
      'expgain+last7days',
      'expgain+last30days',
      'expgain+last365days',
    ]);
  }
  if (utc.hour == 10 && utc.minute == 2) jobs.add('rookmaster');
  if (utc.hour == 10 && utc.minute == 7) jobs.add('bazaar');
  if (utc.hour == 10 && utc.minute == 12) jobs.add('calendar');
  return jobs;
}

class InternalScheduler {
  InternalScheduler(this._tasks);

  final Map<String, Future<void> Function()> _tasks;
  final Set<String> _running = <String>{};
  String? _lastMinuteKey;
  Timer? _timer;

  void start() {
    print('[scheduler] internal scheduler enabled (single replica assumed)');
    _timer = Timer.periodic(const Duration(seconds: 10), (_) => _tick());
  }

  void stop() => _timer?.cancel();

  void _tick() {
    final DateTime now = DateTime.now().toUtc();
    final String key =
        '${now.year}-${now.month}-${now.day}-${now.hour}-${now.minute}';
    if (key == _lastMinuteKey) return;
    _lastMinuteKey = key;
    for (final String name in dueJobs(now)) {
      unawaited(_run(name));
    }
  }

  Future<void> _run(String name) async {
    final Future<void> Function()? task = _tasks[name];
    if (task == null || _running.contains(name)) {
      if (task != null) print('[scheduler] job=$name skipped (still running)');
      return;
    }
    _running.add(name);
    final Stopwatch sw = Stopwatch()..start();
    print('[scheduler] job=$name status=started');
    try {
      await task();
      print('[scheduler] job=$name status=finished duration=${sw.elapsed}');
    } catch (e) {
      print(
          '[scheduler] job=$name status=failed duration=${sw.elapsed} error=$e');
    } finally {
      _running.remove(name);
    }
  }
}
