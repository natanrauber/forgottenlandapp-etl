// In-memory guards/caches that keep the ETL from re-reading large
// Supabase `data` blobs on every scheduled run (egress hardening).
//
// Single-replica assumption: these live in the ETL process, so they
// only help -- and are only correct -- while exactly one ETL replica
// runs (same assumption as the internal scheduler). The database
// remains the source of truth (writes still go to Supabase on every
// run), so a restart simply misses the cache and reads the row back.
// Nothing here is persisted locally.

/// Runs a job at most once per Tibia day in this process. A restart
/// forgets the mark and the job runs once more, which is safe for the
/// idempotent jobs using it (final events upsert/reconcile, online-time
/// period inserts guarded by an existence check).
class OncePerDay {
  String? _doneFor;

  bool shouldRun(String date) => _doneFor != date;

  void markDone(String date) => _doneFor = date;
}

/// Small date-keyed cache. [put] prunes entries older than [keepFrom]
/// so a long-lived process does not accumulate one blob per day.
class DatedCache<T> {
  final Map<String, T> _entries = <String, T>{};

  T? get(String date) => _entries[date];

  void put(String date, T value, {required String keepFrom}) {
    _entries[date] = value;
    _entries.removeWhere(
        (String entryDate, T _) => entryDate.compareTo(keepFrom) < 0);
  }
}

/// Date window summed into an online-time period table, preserving the
/// pre-existing semantics exactly: the old per-date loop walked
/// `DT.tibia.range(now - period, now - 1 day)`, which yields
/// [today - days, today - 2] inclusive (yesterday itself is excluded,
/// even though the period row is dated yesterday). Keeping the window
/// unchanged means the single range fetch derives the same
/// period totals; changing the window is a separate product decision.
({String start, String end}) onlinePeriodWindow(String today, int days) {
  final DateTime date = DateTime.parse(today);
  String format(DateTime d) => d.toIso8601String().substring(0, 10);
  return (
    start: format(date.subtract(Duration(days: days))),
    end: format(date.subtract(const Duration(days: 2))),
  );
}

bool inOnlinePeriodWindow(String date, String today, int days) {
  final ({String start, String end}) window = onlinePeriodWindow(today, days);
  return date.compareTo(window.start) >= 0 && date.compareTo(window.end) <= 0;
}
