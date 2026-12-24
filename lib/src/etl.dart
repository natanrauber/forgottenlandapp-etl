import 'dart:io';
import 'dart:math';

import 'package:forgottenlandapp_adapters/adapters.dart';
import 'package:forgottenlandapp_models/models.dart';
import 'package:forgottenlandapp_utils/utils.dart';
import 'package:shelf/shelf.dart';
import 'package:shelf_router/shelf_router.dart';
import 'package:universal_html/controller.dart';

import 'egress_cache.dart';
import 'event_calendar.dart';

abstract class IETL {
  Future<Response> expRecord(Request request);
  Future<Response> currentExp(Request request);
  Future<Response> expGainedToday(Request request);
  Future<Response> expGainedYesterday(Request request);
  Future<Response> expGainedLast7Days(Request request);
  Future<Response> expGainedLast30Days(Request request);
  Future<Response> expGainedLast365Days(Request request);
  Future<Response> events(Request request);
  Future<Response> eventsBackfill(Request request);
  Future<Response> eventsEnrichDeaths(Request request);
  Future<Response> registerOnlinePlayers(Request request);
  Future<Response> rookmaster(Request request);
  Future<Response> bazaar(Request request);
  Future<Response> calendar(Request request);
  Future<Response> calcSkillPoints(Request request);
}

// Extract, Transform, Load.
class ETL implements IETL {
  ETL(this.env, this.databaseClient, this.httpClient);

  final Env env;
  final IDatabaseClient databaseClient;
  final IHttpClient httpClient;

  // Wall-clock 5-minute bucket of the last online-time credit, carried from
  // _getOnlineTimeToday to _saveOnlineTimeToday so it can be persisted in
  // the stored row. See _getOnlineTimeToday.
  int? _onlineCreditBucket;

  // Egress hardening (single ETL replica assumed, same as the internal
  // scheduler): write-through in-memory copies of the large `data`
  // blobs this process itself writes, so hourly/5-minute jobs stop
  // re-downloading them from Supabase. The database stays the source
  // of truth -- every cache miss (startup, restart, day rollover)
  // reads the row back. Record caches are filled only after the write
  // succeeds; the online-time accumulation is the one exception,
  // documented in _getOnlineTimeToday. See egress_cache.dart.
  final OncePerDay _finalEventsGuard = OncePerDay();
  final OncePerDay _onlinePeriodsGuard = OncePerDay();
  final DatedCache<Record> _expRecordCache = DatedCache<Record>();
  ({Record record, String? timestamp})? _currentExpCache;
  ({String date, Online online, int? bucket})? _onlineTimeCache;

  // Set by _getBoundaryDeaths when a disappeared character could not
  // be verified, so the final-events guard is not marked done and the
  // next hourly run retries instead of losing the boundary pair.
  bool _boundaryCheckFailed = false;

  // Cached Records are copied in and out: exp diffs mutate entry
  // values in place, and a shared instance would corrupt the cache.
  Record _copyRecord(Record record) => Record.fromJson(record.toJson());

  @override
  Future<Response> expRecord(Request request) async {
    if (_expRecordCache.get(DT.tibia.today()) != null) return ApiResponse.accepted();
    if (await _exists('exp-record', <String, Object>{'date': DT.tibia.today()})) return ApiResponse.accepted();
    return _getCurrentExp('exp-record', 'insert');
  }

  @override
  Future<Response> currentExp(Request request) async => _getCurrentExp('current-exp', 'update');

  Future<Response> _getCurrentExp(String table, String operation) async {
    try {
      Record record = await _loadCurrentExp();
      if (record.list.isEmpty) return ApiResponse.noContent();
      await _saveCurrentExp(record, table, operation);
      return ApiResponse.success();
    } catch (e) {
      print('ETL _getCurrentExp($table, $operation) failed: $e');
      return ApiResponse.error(e);
    }
  }

  Future<Record> _loadCurrentExp() async {
    List<World> worlds = await _getWorlds();
    Record currentExp = Record(list: <HighscoresEntry>[]);
    List<World> failed = <World>[];

    // Worlds are loaded in parallel batches. Paginating every world
    // sequentially (with a delay per page) takes longer than the platform's
    // ~270s request limit, so the request is killed before the snapshot is
    // saved and the exp-record/current-exp rows never update.
    const int batchSize = 4;
    for (int start = 0; start < worlds.length; start += batchSize) {
      int end = min(start + batchSize, worlds.length);
      List<List<HighscoresEntry>?> batch = await Future.wait(<Future<List<HighscoresEntry>?>>[
        for (int i = start; i < end; i++) _tryLoadWorldExp(worlds[i], failed),
      ]);
      for (List<HighscoresEntry>? entries in batch) {
        if (entries != null) currentExp.list.addAll(entries);
      }
    }

    // Retry failed worlds sequentially. Parallel batches can overload the
    // self-hosted TibiaData instance and fail pages that succeed on their
    // own. A world that still fails is skipped: one world missing from the
    // snapshot is preferable to losing the whole snapshot (and every
    // exp-gain endpoint with it).
    for (World world in failed) {
      print('Retrying world ${world.name} sequentially after parallel load failure');
      try {
        List<HighscoresEntry> entries = await _loadWorldExp(world);
        currentExp.list.addAll(entries);
      } catch (e) {
        print('Skipping world ${world.name} after sequential retry failure: $e');
      }
    }

    currentExp.list.sort((HighscoresEntry a, HighscoresEntry b) => (b.value ?? 0).compareTo(a.value ?? 0));
    return currentExp;
  }

  Future<List<HighscoresEntry>?> _tryLoadWorldExp(World world, List<World> failed) async {
    try {
      return await _loadWorldExp(world);
    } catch (e) {
      print('Failed to load world ${world.name} in parallel batch: $e');
      failed.add(world);
      return null;
    }
  }

  Future<List<HighscoresEntry>> _loadWorldExp(World world) async {
    List<HighscoresEntry> entries = <HighscoresEntry>[];
    Record? aux;
    int page = 1;
    int i = 0;
    bool retry = false;
    bool loadNext = false;
    late MyHttpResponse response;

    do {
      await Future<void>.delayed(Duration(milliseconds: 400));

      if (retry) {
        i++;
      } else {
        i = 0;
      }

      aux = null;
      response = await httpClient.get(
        '${env[EnvVar.pathTibiaDataApiSelfHosted]}/highscores/$world/experience/none/$page',
      );

      if (response.success) {
        aux = Record.fromJson(response.dataAsMap['highscores'] as Map<String, dynamic>);
        aux.list.removeWhere((HighscoresEntry e) => (e.level ?? 0) < 30);
        entries.addAll(aux.list);
        page++;
      }

      retry = !response.success && i < 5;
      loadNext = aux?.list.isNotEmpty == true && (aux?.list.last.level ?? 0) >= 30;
    } while (retry || loadNext);

    if (!response.success) {
      throw Exception('Failed to load highscores for world ${world.name} at page $page after ${i + 1} attempts');
    }
    return entries;
  }

  Future<List<World>> _getWorlds() async {
    final MyHttpResponse response = await httpClient.get('${env[EnvVar.pathTibiaDataApi]}/worlds');

    if (response.dataAsMap['worlds'] is! Map) return <World>[];
    if (response.dataAsMap['worlds']['regular_worlds'] is! List) return <World>[];

    List<dynamic> data = response.dataAsMap['worlds']['regular_worlds'];
    List<World> worlds = <World>[];

    for (dynamic e in data) {
      if (e is Map<String, dynamic>) worlds.add(World.fromJson(e));
    }
    return worlds;
  }

  Future<dynamic> _saveCurrentExp(Record record, String table, String operation) async {
    String timestamp = DT.germany.timeStamp();
    if (operation == 'update') {
      Map<String, dynamic> values = <String, dynamic>{
        'data': record.toJson(),
        'timestamp': timestamp,
      };
      dynamic result = await databaseClient.from(table).update(values).match(<String, Object>{'world': 'All'});
      if (table == 'current-exp') {
        _currentExpCache = (record: _copyRecord(record), timestamp: timestamp);
      }
      return result;
    }
    String today = DT.tibia.today();
    Map<String, dynamic> values = <String, dynamic>{
      'date': today,
      'world': 'All',
      'data': record.toJson(),
      'timestamp': timestamp,
    };
    dynamic result = await databaseClient.from(table).insert(values);
    if (table == 'exp-record') {
      _expRecordCache.put(today, _copyRecord(record), keepFrom: DT.tibia.yesterday());
    }
    return result;
  }

  // exp-record snapshot for [date], from the write-through cache when
  // present (today's baseline and yesterday's final-diff snapshot are
  // the hot ones); a miss reads the row (selecting only `data`) and
  // caches a copy. Callers may mutate the returned Record.
  Future<Record> _getExpRecord(String date) async {
    Record? cached = _expRecordCache.get(date);
    if (cached != null) return _copyRecord(cached);
    Record record = await _getWhere('exp-record', date);
    _expRecordCache.put(date, _copyRecord(record), keepFrom: DT.tibia.yesterday());
    return record;
  }

  // Latest current-exp snapshot plus its stored timestamp, from the
  // write-through cache when present; a miss (startup/restart) reads
  // the row once, selecting only the columns used.
  Future<({Record record, String? timestamp})> _getCurrentExpCached() async {
    ({Record record, String? timestamp})? cached = _currentExpCache;
    if (cached != null) return (record: _copyRecord(cached.record), timestamp: cached.timestamp);
    dynamic response = await databaseClient.from('current-exp').select('data,timestamp').single();
    Record record = Record.fromJson(response['data']);
    String? timestamp = response['timestamp'] is String ? response['timestamp'] as String : null;
    _currentExpCache = (record: _copyRecord(record), timestamp: timestamp);
    return (record: record, timestamp: timestamp);
  }

  @override
  Future<Response> expGainedToday(Request request) async {
    try {
      Record result = await _calcExpGainToday();
      _recordAddMissingRank(result);
      if (result.list.isEmpty) return ApiResponse.noContent();
      await _saveExpGain('exp-gain-today', DT.tibia.today(), result, deleteOlder: true, canUpdate: true);
      return ApiResponse.success();
    } catch (e) {
      return ApiResponse.error(e);
    }
  }

  Future<Record> _calcExpGainToday() async {
    Record start = await _getExpRecord(DT.tibia.today());
    Record end = (await _getCurrentExpCached()).record;
    Record result = Record(list: <HighscoresEntry>[]);
    result.list.addAll(_getExpDiff(start, end));
    result.list.sort((HighscoresEntry a, HighscoresEntry b) => (b.value ?? 0).compareTo(a.value ?? 0));
    return result;
  }

  @override
  Future<Response> expGainedYesterday(Request request) async {
    if (await _exists('exp-gain-last-day', <String, Object>{'date': DT.tibia.yesterday()})) {
      return ApiResponse.accepted();
    }

    try {
      Record result = await _getExpGainRange(DT.tibia.yesterday(), DT.tibia.today());
      _recordAddMissingRank(result);
      if (result.list.isEmpty) return ApiResponse.noContent();
      await _saveExpGain('exp-gain-last-day', DT.tibia.yesterday(), result, deleteOlder: false);
      return ApiResponse.success();
    } catch (e) {
      return ApiResponse.error(e);
    }
  }

  @override
  Future<Response> expGainedLast7Days(Request request) async {
    if (await _exists('exp-gain-period', <String, Object>{'period': '7days', 'date': DT.tibia.yesterday()})) {
      return ApiResponse.accepted();
    }

    try {
      Record result = await _getExpGainRange(DT.tibia.aWeekAgo(), DT.tibia.today());
      _recordAddMissingRank(result);
      if (result.list.isEmpty) return ApiResponse.noContent();
      await _saveExpGainPeriod('7days', DT.tibia.yesterday(), result);
      return ApiResponse.success();
    } catch (e) {
      return ApiResponse.error(e);
    }
  }

  @override
  Future<Response> expGainedLast30Days(Request request) async {
    if (await _exists('exp-gain-period', <String, Object>{'period': '30days', 'date': DT.tibia.yesterday()})) {
      return ApiResponse.accepted();
    }

    try {
      Record result = await _getExpGainRange(DT.tibia.aMonthAgo(), DT.tibia.today());
      _recordAddMissingRank(result);
      if (result.list.isEmpty) return ApiResponse.noContent();
      await _saveExpGainPeriod('30days', DT.tibia.yesterday(), result);
      return ApiResponse.success();
    } catch (e) {
      return ApiResponse.error(e);
    }
  }

  @override
  Future<Response> expGainedLast365Days(Request request) async {
    if (await _exists('exp-gain-period', <String, Object>{'period': '365days', 'date': DT.tibia.yesterday()})) {
      return ApiResponse.accepted();
    }

    try {
      Record result = await _getExpGainRange(DT.tibia.aYearAgo(), DT.tibia.today());
      _recordAddMissingRank(result);
      if (result.list.isEmpty) return ApiResponse.noContent();
      await _saveExpGainPeriod('365days', DT.tibia.yesterday(), result);
      return ApiResponse.success();
    } catch (e) {
      return ApiResponse.error(e);
    }
  }

  // Character events (level advancements, level downs and deaths),
  // derived by diffing exp snapshots. A level increase is an advancement.
  // A level decrease emits a pair: a regression row (previous_level ->
  // level, exp_before -> exp_after, so exp lost = exp_before - exp_after)
  // immediately followed in the feed by a death row carrying the
  // killer/reason details. An exp drop at the same level is a death only
  // (no level was lost). One event per character per day per type.
  // Death rows are enriched with killer/reason from the character page
  // (see _enrichDeaths). Runs hourly at :55, after currentexp/exprecord
  // at :50, and does two diffs:
  //
  // 1. Final daily events for YESTERDAY: yesterday's exp-record snapshot
  //    against today's. The movement between the two snapshots happened
  //    during yesterday (the Tibia day between the two server saves), so
  //    events are dated yesterday -- the movement day -- matching how
  //    exp-gain attributes the same diff. Dating them today registered
  //    every event one day late.
  // 2. Provisional intraday events for TODAY: today's exp-record baseline
  //    (taken just after the server save) against the hourly current-exp
  //    snapshot, dated today. There is no provisional flag in the schema:
  //    rows dated the current Tibia day are provisional by definition and
  //    become final when tomorrow's run recomputes them as yesterday's
  //    diff. A character who crosses level 30 intraday is not in the
  //    baseline, so no event is registered for them that day (known
  //    limitation, same as the daily diff).
  //
  // Both diffs reconcile: rows for the date that are not in the freshly
  // computed set are deleted, except death rows (see _reconcileEvents).
  // Intraday that removes level flicker (an advancement lost to a death,
  // a regression recovered later in the day); in the final diff it
  // removes yesterday's provisional level orphans the same way.
  // Reconciliation is skipped when the
  // newer snapshot looks partial (worlds skipped while loading), so a
  // partial snapshot never mass-deletes rows.
  @override
  Future<Response> events(Request request) async {
    try {
      String yesterdayDate = DT.tibia.yesterday();
      String todayDate = DT.tibia.today();
      // Final events are computed once per Tibia day: the two snapshots
      // they diff never change intraday, so the old hourly rerun only
      // re-downloaded both blobs and re-upserted the same rows. The
      // guard is in-memory, so a restart reruns the (idempotent) final
      // diff once. It is only marked done after a non-partial diff
      // whose boundary-death checks all resolved (see below), so a
      // partial snapshot or a failed character lookup still retries
      // on the next hourly run. Intraday provisional events and death
      // enrichment keep running hourly either way.
      bool runFinal = _finalEventsGuard.shouldRun(yesterdayDate);
      bool hasYesterday = runFinal &&
          (_expRecordCache.get(yesterdayDate) != null ||
              await _exists('exp-record', <String, Object>{'date': yesterdayDate}));
      bool hasToday = _expRecordCache.get(todayDate) != null ||
          await _exists('exp-record', <String, Object>{'date': todayDate});
      Record? todayBaseline = hasToday ? await _getExpRecord(todayDate) : null;

      int finalCount = 0;
      int finalDeleted = 0;
      bool didFinal = false;
      if (!runFinal) {
        print('ETL events final skipped: already computed for $yesterdayDate in this process');
        didFinal = true;
      } else if (hasYesterday && todayBaseline != null) {
        Record yesterday = await _getExpRecord(yesterdayDate);
        List<Map<String, dynamic>> events = _getEvents(yesterday, todayBaseline, yesterdayDate);
        events.addAll(await _getBoundaryDeaths(yesterday, todayBaseline, yesterdayDate));
        finalCount = events.length;
        print('ETL events final: $finalCount event(s) for $yesterdayDate');
        // Single batch upsert on the (character, date, type, death_time) unique key
        // instead of row-by-row inserts behind an "already ran" guard: a
        // partial failure used to leave some of the day's rows in the
        // table, the guard then treated the day as done, and the rest of
        // the day's events were lost (issue #12). Upserting makes reruns
        // idempotent, so a failed run can simply be retried. The event
        // maps carry no killer/reason keys, so the upsert never wipes
        // enrichment already filled on a death row.
        if (events.isNotEmpty) {
          await databaseClient.from('character-events').upsert(await _withoutExpandedDeaths(events), onConflict: 'character,date,type,death_time');
        }
        if (_isPartialSnapshot(yesterday, todayBaseline)) {
          // Not marked done: retry next hour in case the snapshot is
          // repaired, instead of losing reconciliation for the day.
          print('ETL events final: skipping reconciliation for $yesterdayDate, '
              "today's snapshot looks partial (${_disappearedCount(yesterday, todayBaseline)} disappeared, "
              '${yesterday.list.length} -> ${todayBaseline.list.length} characters)');
        } else {
          finalDeleted = await _reconcileEvents(yesterdayDate, events);
          if (_boundaryCheckFailed) {
            print('ETL events final: boundary-death check unresolved for $yesterdayDate, '
                'retrying on the next run instead of marking the day done');
          } else {
            _finalEventsGuard.markDone(yesterdayDate);
          }
        }
        didFinal = true;
      } else {
        print('ETL events final skipped: missing exp-record snapshot(s) '
            '(yesterday $yesterdayDate: $hasYesterday, today $todayDate: $hasToday)');
      }

      ({int events, int deleted, bool ran}) intraday = (events: 0, deleted: 0, ran: false);
      if (todayBaseline != null) {
        intraday = await _runIntradayEvents(todayBaseline, todayDate);
      } else {
        // First hour after the server save, before /exprecord lands the
        // baseline: nothing to diff current-exp against yet.
        print('ETL events intraday skipped: no exp-record baseline for $todayDate yet');
      }

      // Enrich after both diffs, so provisional deaths get killer/reason
      // the same hour they appear. A provisional death's killer can be
      // from an earlier death the same day if the character died, recovered
      // and died again; the row is single per day/type and the latest
      // same-day death wins on enrichment, which is acceptable.
      await _enrichDeaths();
      print('ETL events done: final=$finalCount (deleted $finalDeleted) for $yesterdayDate, '
          'provisional=${intraday.events} (deleted ${intraday.deleted}) for $todayDate');
      if (!didFinal && !intraday.ran) return ApiResponse.noContent();
      return ApiResponse.success();
    } catch (e) {
      print('ETL events failed: $e');
      return ApiResponse.error(e);
    }
  }

  // Provisional intraday events for [todayDate]: diff today's exp-record
  // [baseline] against the hourly current-exp snapshot. Skipped (logged,
  // never failing the final diff) when current-exp is missing, stale
  // (timestamped on an earlier Tibia day, e.g. the :50 refresh has not run
  // yet after the server save -- diffing yesterday's current-exp against
  // today's baseline would invent events), empty, or partial.
  Future<({int events, int deleted, bool ran})> _runIntradayEvents(Record baseline, String todayDate) async {
    try {
      ({Record record, String? timestamp}) cached = await _getCurrentExpCached();
      String? currentExpDate = _tibiaDateFromGermanyTimestamp(cached.timestamp);
      if (currentExpDate != todayDate) {
        print('ETL events intraday skipped: current-exp timestamp "${cached.timestamp}" '
            'is Tibia date $currentExpDate, not today $todayDate (stale or unparseable)');
        return (events: 0, deleted: 0, ran: false);
      }
      Record current = cached.record;
      if (current.list.isEmpty) {
        print('ETL events intraday skipped: current-exp is empty');
        return (events: 0, deleted: 0, ran: false);
      }
      if (_isPartialSnapshot(baseline, current)) {
        print('ETL events intraday skipped: current-exp looks partial '
            '(${_disappearedCount(baseline, current)} disappeared, '
            '${baseline.list.length} -> ${current.list.length} characters); '
            'not upserting or reconciling this hour');
        return (events: 0, deleted: 0, ran: false);
      }
      List<Map<String, dynamic>> events = _getEvents(baseline, current, todayDate);
      events.addAll(await _getBoundaryDeaths(baseline, current, todayDate));
      print('ETL events provisional: ${events.length} event(s) for $todayDate '
          '(current-exp timestamp "${cached.timestamp}")');
      if (events.isNotEmpty) {
        await databaseClient.from('character-events').upsert(await _withoutExpandedDeaths(events), onConflict: 'character,date,type,death_time');
      }
      int deleted = await _reconcileEvents(todayDate, events);
      return (events: events.length, deleted: deleted, ran: true);
    } catch (e) {
      print('ETL events intraday failed: $e');
      return (events: 0, deleted: 0, ran: false);
    }
  }

  // Deletes character-events rows for [date] that are not in [events]
  // (matched on character+type; the date is fixed), returning how many
  // were deleted. Rows in the set -- including enriched death rows -- are
  // never touched. A mass orphan count means something is wrong with the
  // diff rather than that dozens of provisional events all reverted, so
  // reconciliation is skipped instead of mass-deleting.
  Future<int> _reconcileEvents(String date, List<Map<String, dynamic>> events) async {
    List<dynamic> rows =
        await databaseClient.from('character-events').select('id,character,type').eq('date', date);
    Set<String> keep = <String>{
      for (final Map<String, dynamic> event in events) '${event['character']}|${event['type']}',
    };
    List<dynamic> orphans = rows
        .where((dynamic row) =>
            !keep.contains('${row['character']}|${row['type']}') &&
            // Death rows are never reconciled away: a detected death
            // stays even if exp/level recovered past the baseline
            // before enrichment confirmed it. Enrichment replaces the
            // placeholder with real death rows; an unconfirmed
            // placeholder is kept rather than risk losing the death.
            row['type'] != 'death')
        .toList();
    if (orphans.isEmpty) return 0;
    const int maxReconcileDeletes = 50;
    if (orphans.length > maxReconcileDeletes) {
      print('ETL events reconcile $date skipped: ${orphans.length} orphan row(s) '
          '(over $maxReconcileDeletes), refusing to mass-delete');
      return 0;
    }
    for (final dynamic row in orphans) {
      if (row['id'] != null) {
        await databaseClient.from('character-events').delete().eq('id', row['id'] as Object);
      } else {
        await databaseClient
            .from('character-events')
            .delete()
            .eq('character', row['character'] as Object)
            .eq('date', date)
            .eq('type', row['type'] as Object);
      }
      print('ETL events reconcile $date: deleted orphan ${row['character']} ${row['type']}');
    }
    return orphans.length;
  }

  // Characters present in [before] but absent from [after]. Cumulative
  // over the diff window (a whole Tibia day for the final diff, since the
  // baseline for intraday), so the threshold matches the boundary
  // boundary-death check: over 50 disappearances means a world was skipped
  // while loading the newer snapshot, not dozens of deaths/departures. A
  // total count drop over 10% is partial by the same reasoning.
  int _disappearedCount(Record before, Record after) {
    Set<String?> afterNames = after.list.map((HighscoresEntry e) => e.name).toSet();
    return before.list.where((HighscoresEntry e) => e.name != null && !afterNames.contains(e.name)).length;
  }

  bool _isPartialSnapshot(Record before, Record after) =>
      _disappearedCount(before, after) > 50 || after.list.length < before.list.length * 0.9;

  // Tibia date of a DT.germany.timeStamp() value ("Dec 13 2026, 06:50:00
  // CET"): Germany wall time is Tibia time plus 10 hours, so subtract 10
  // hours from the parsed wall time. Null when unparseable.
  String? _tibiaDateFromGermanyTimestamp(dynamic timestamp) {
    if (timestamp is! String) return null;
    RegExpMatch? match =
        RegExp(r'^(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) (\d{2}) (\d{4}), (\d{2}):(\d{2}):(\d{2})')
            .firstMatch(timestamp);
    if (match == null) return null;
    const Map<String, int> months = <String, int>{
      'Jan': 1,
      'Feb': 2,
      'Mar': 3,
      'Apr': 4,
      'May': 5,
      'Jun': 6,
      'Jul': 7,
      'Aug': 8,
      'Sep': 9,
      'Oct': 10,
      'Nov': 11,
      'Dec': 12,
    };
    DateTime germanyWall = DateTime.utc(
      int.parse(match.group(3)!),
      months[match.group(1)!]!,
      int.parse(match.group(2)!),
      int.parse(match.group(4)!),
      int.parse(match.group(5)!),
      int.parse(match.group(6)!),
    );
    return germanyWall.subtract(const Duration(hours: 10)).toIso8601String().substring(0, 10);
  }

  // Manual events backfill: recomputes events for the last <days> movement
  // dates (ending yesterday, the last complete Tibia day) from the stored
  // exp-record snapshots, diffing snapshot(date) against snapshot(date + 1)
  // for each movement date with the same computation as /events, so rows
  // are dated the day the movement happened. Dates whose snapshots are
  // missing are skipped
  // and reported, never failing the whole run. Upserting on the
  // (character, date, type, death_time) unique key makes reruns idempotent, so this
  // can be triggered repeatedly (e.g. /events/backfill/10) without
  // duplicating rows. Manual trigger only: no cron calls this.
  //
  // Limitation: the boundary-death check verifies disappeared
  // characters against their CURRENT TibiaData state, which is only
  // meaningful for the latest diff (yesterday's movement). Past dates skip
  // that check (a character
  // who disappeared on a past date cannot be verified retroactively), so
  // backfilled past dates contain no level-30 boundary regression+death pairs. Backfill
  // upserts only; it does not delete pre-existing rows for those dates.
  @override
  Future<Response> eventsBackfill(Request request) async {
    int? days = int.tryParse(request.params['days'] ?? '');
    if (days == null || days < 1 || days > 60) {
      print('ETL events backfill rejected: invalid days "${request.params['days']}" (expected integer 1..60)');
      return ApiResponse.notAcceptable();
    }

    try {
      print('ETL events backfill started: last $days day(s)');
      List<Map<String, dynamic>> summary = <Map<String, dynamic>>[];
      DateTime today = DateTime.parse(DT.tibia.today());
      // Oldest first, so the summary reads chronologically. Each date is
      // two snapshot reads plus one upsert, so even 60 days stays
      // under the platform's ~270s request limit.
      for (int i = days; i >= 1; i--) {
        String date = today.subtract(Duration(days: i)).toIso8601String().substring(0, 10);
        summary.add(await _backfillEventsForDate(date, includeBoundaryDeaths: i == 1));
      }
      print('ETL events backfill finished: $summary');
      return ApiResponse.success(data: summary);
    } catch (e) {
      print('ETL events backfill failed: $e');
      return ApiResponse.error(e);
    }
  }

  // [date] is the movement date: diff snapshot(date) against
  // snapshot(date + 1) and date the resulting events [date].
  Future<Map<String, dynamic>> _backfillEventsForDate(String date, {required bool includeBoundaryDeaths}) async {
    String nextDate = DateTime.parse(date).add(const Duration(days: 1)).toIso8601String().substring(0, 10);
    try {
      bool hasPrevious = await _exists('exp-record', <String, Object>{'date': date});
      bool hasCurrent = await _exists('exp-record', <String, Object>{'date': nextDate});
      if (!hasPrevious || !hasCurrent) {
        String missing = <String>[
          if (!hasPrevious) date,
          if (!hasCurrent) nextDate,
        ].join(', ');
        print('ETL events backfill $date skipped: missing exp-record snapshot(s) for $missing');
        return <String, dynamic>{'date': date, 'events': 0, 'skipped': 'missing exp-record snapshot for $missing'};
      }

      Record previous = await _getWhere('exp-record', date);
      Record current = await _getWhere('exp-record', nextDate);
      List<Map<String, dynamic>> events = _getEvents(previous, current, date);
      if (includeBoundaryDeaths) {
        events.addAll(await _getBoundaryDeaths(previous, current, date));
      }
      if (events.isNotEmpty) {
        await databaseClient.from('character-events').upsert(await _withoutExpandedDeaths(events), onConflict: 'character,date,type,death_time');
      }
      print('ETL events backfill $date: ${events.length} event(s) upserted');
      return <String, dynamic>{'date': date, 'events': events.length};
    } catch (e) {
      print('ETL events backfill $date failed: $e');
      return <String, dynamic>{'date': date, 'events': 0, 'skipped': 'failed, see server log'};
    }
  }

  bool _isSentinelDeath(dynamic row) =>
      row['death_time']?.toString().startsWith('${row['date']}T00:00:00') ?? true;

  // Drops placeholder deaths already expanded into real death rows, so
  // reruns never resurrect the placeholder next to its expansions.
  Future<List<Map<String, dynamic>>> _withoutExpandedDeaths(List<Map<String, dynamic>> events) async {
    if (!events.any((Map<String, dynamic> e) => e['type'] == 'death')) return events;
    List<dynamic> rows = await databaseClient
        .from('character-events')
        .select('character,date,death_time')
        .eq('type', 'death')
        .eq('date', events.first['date'] as Object);
    Set<String> expanded = <String>{
      for (final dynamic row in rows)
        if (!_isSentinelDeath(row)) '${row['character']}|${row['date']}',
    };
    return events
        .where((Map<String, dynamic> e) => e['type'] != 'death' || !expanded.contains('${e['character']}|${e['date']}'))
        .toList();
  }

  // Death-reason enrichment (multi-death expansion):
  // death rows start as placeholders with NULL killer/reason. For each
  // placeholder younger than 7 days, look the character up on
  // TibiaData and fill killer/reason from the
  // character page deaths list. Candidates are only deaths whose Tibia
  // date equals the placeholder date (eligibility guard: deaths from
  // earlier days may predate Rookgaard/no-vocation/level-30 eligibility
  // and never create or fill rows). Each same-day death becomes its own
  // row (real death_time, assists in their own column, reason verbatim)
  // and the sentinel placeholder is deleted. Per-character
  // failures are logged and skipped, never failing the job; rows with
  // no candidate stay NULL and are retried while younger than 7 days.
  @override
  Future<Response> eventsEnrichDeaths(Request request) async {
    try {
      int days = int.tryParse(request.url.queryParameters['days'] ?? '') ?? 7;
      Map<String, dynamic> summary = await _enrichDeaths(days: days.clamp(1, 90));
      return ApiResponse.success(data: summary);
    } catch (e) {
      print('ETL events enrich-deaths failed: $e');
      return ApiResponse.error(e);
    }
  }

  Future<Map<String, dynamic>> _enrichDeaths({int days = 7}) async {
    Map<String, dynamic> summary = <String, dynamic>{
      'placeholders': 0,
      'filled': 0,
      'expandedRows': 0,
      'noCandidate': 0,
      'failed': 0,
      'details': <String>[],
    };
    try {
      String cutoff = DateTime.parse(DT.tibia.today()).subtract(Duration(days: days)).toIso8601String().substring(0, 10);
      List<dynamic> placeholders = await databaseClient
          .from('character-events')
          .select('id,character,world,date,level,previous_level,exp_before,exp_after,death_time')
          .eq('type', 'death')
          .gte('date', cutoff);
      placeholders = placeholders.where((dynamic row) => _isSentinelDeath(row)).toList();
      summary['placeholders'] = placeholders.length;
      if (placeholders.isEmpty) return summary;

      // One character fetch per character, however many placeholder rows.
      Map<String, Map<String, dynamic>?> cache = <String, Map<String, dynamic>?>{};
      for (final dynamic row in placeholders) {
        try {
          String name = row['character'].toString();
          if (!cache.containsKey(name)) cache[name] = await _getCharacterFullData(name);
          Map<String, dynamic>? full = cache[name];
          if (full == null) {
            summary['failed'] = (summary['failed'] as int) + 1;
            continue;
          }
          List<Map<String, dynamic>> matches = _matchDeaths(row, full);
          if (matches.isEmpty) {
            summary['noCandidate'] = (summary['noCandidate'] as int) + 1;
            (summary['details'] as List<String>).add('$name ${row['date']}: ${_noMatchReason(row, full)}');
            continue;
          }
          await databaseClient
              .from('character-events')
              .upsert(matches, onConflict: 'character,date,type,death_time');
          await databaseClient.from('character-events').delete().eq('id', row['id'] as Object);
          summary['filled'] = (summary['filled'] as int) + 1;
          summary['expandedRows'] = (summary['expandedRows'] as int) + matches.length;
          print('ETL enrich-deaths: $name ${row['date']} expanded into ${matches.length} death row(s)');
        } catch (e) {
          summary['failed'] = (summary['failed'] as int) + 1;
          print('ETL enrich-deaths failed for ${row['character']} ${row['date']}: $e');
        }
      }
      print('ETL enrich-deaths: $summary');
    } catch (e) {
      print('ETL enrich-deaths failed: $e');
    }
    return summary;
  }

  // Expanded death rows matching a placeholder row. Eligibility:
  // character currently Rookgaard + no vocation; death Tibia date equals
  // the placeholder date; level at death >= 30 (29 allowed for the
  // 30->29 boundary death pair, where the placeholder row level is
  // the pre-drop level (<= 30) and previous_level >= 30).
  List<Map<String, dynamic>> _matchDeaths(dynamic row, Map<String, dynamic> full) {
    dynamic inner = full['character'];
    if (inner is! Map<String, dynamic>) return <Map<String, dynamic>>[];
    String vocation = (inner['vocation'] as String? ?? '').toLowerCase();
    String residence = (inner['residence'] as String? ?? '').toLowerCase();
    if (residence != 'rookgaard' || (vocation.isNotEmpty && vocation != 'none')) return <Map<String, dynamic>>[];

    dynamic deaths = full['deaths'];
    if (deaths is! List) return <Map<String, dynamic>>[];
    String date = row['date'].toString();
    int rowLevel = (row['level'] as num?)?.toInt() ?? 0;
    int previousLevel = (row['previous_level'] as num?)?.toInt() ?? 0;

    List<Map<String, dynamic>> candidates = <Map<String, dynamic>>[];
    for (final dynamic death in deaths) {
      if (death is! Map<String, dynamic>) continue;
      DateTime? time = DateTime.tryParse(death['time']?.toString() ?? '');
      if (time == null || _tibiaDate(time.toUtc()) != date) continue;
      int level = (death['level'] as num?)?.toInt() ?? 0;
      bool levelOk = level >= 30 || (level == 29 && rowLevel <= 30 && previousLevel >= 30);
      if (!levelOk) continue;
      candidates.add(death);
    }
    return <Map<String, dynamic>>[
      for (final Map<String, dynamic> death in candidates)
        <String, dynamic>{
          'character': row['character'],
          'world': row['world'],
          'type': 'death',
          'level': (death['level'] as num?)?.toInt() ?? row['level'],
          'previous_level': row['previous_level'],
          'exp_before': row['exp_before'],
          'exp_after': row['exp_after'],
          'date': date,
          'death_time': DateTime.parse(death['time'].toString()).toUtc().toIso8601String(),
          'killer': _names(death['killers']).isEmpty ? 'unknown' : _names(death['killers']).join(', '),
          'assists': _names(death['assists']).isEmpty ? null : _names(death['assists']).join(', '),
          'reason': (death['reason']?.toString().isNotEmpty ?? false)
              ? death['reason'].toString()
              : 'Died at Level ${death['level']} by ${_names(death['killers']).join(', ')}.',
        },
    ];
  }

  // Why a placeholder found no candidate, for the enrich summary/log:
  // distinguishes eligibility rejection from missing/aged-out deaths
  // and from date mismatches.
  String _noMatchReason(dynamic row, Map<String, dynamic> full) {
    dynamic inner = full['character'];
    if (inner is! Map<String, dynamic>) return 'unexpected character shape';
    String vocation = (inner['vocation'] as String? ?? '').toLowerCase();
    String residence = (inner['residence'] as String? ?? '').toLowerCase();
    if (residence != 'rookgaard' || (vocation.isNotEmpty && vocation != 'none')) {
      return 'not eligible now (residence=$residence, vocation=$vocation)';
    }
    dynamic deaths = full['deaths'];
    if (deaths is! List || deaths.isEmpty) return 'no deaths in lookup';
    List<String> dates = <String>[
      for (final dynamic death in deaths)
        if (death is Map && death['time'] != null)
          '${_tibiaDate(DateTime.parse(death['time'].toString()).toUtc())} lv${death['level']}',
    ];
    return 'deaths on other dates/levels: ${dates.join(', ')}';
  }

  List<String> _names(dynamic list) {
    if (list is! List) return <String>[];
    return <String>[
      for (final dynamic entry in list)
        if (entry is Map && entry['name'] != null) entry['name'].toString(),
    ];
  }

  // Tibia date of a UTC instant: Tibia time is Germany (Europe/Berlin)
  // minus 10 hours, so UTC-9 in winter (CET) and UTC-8 in summer (CEST).
  // Berlin DST: last Sunday of March 01:00 UTC to last Sunday of
  // October 01:00 UTC.
  String _tibiaDate(DateTime utc) {
    int year = utc.year;
    DateTime dstStart = _lastSundayUtc(year, 3).add(const Duration(hours: 1));
    DateTime dstEnd = _lastSundayUtc(year, 10).add(const Duration(hours: 1));
    bool summer = utc.isAfter(dstStart) && utc.isBefore(dstEnd);
    DateTime tibia = utc.add(Duration(hours: summer ? -8 : -9));
    return tibia.toIso8601String().substring(0, 10);
  }

  DateTime _lastSundayUtc(int year, int month) {
    DateTime lastDay = DateTime.utc(year, month + 1, 0);
    return lastDay.subtract(Duration(days: lastDay.weekday % 7));
  }

  // Full character payload (inner character + deaths list). The
  // self-hosted TibiaData instance returns no deaths list (verified
  // live 2026-12-13: every placeholder came back "no deaths in
  // lookup"), so enrichment reads the public TibiaData API -- the same
  // source the API character endpoint uses -- with the self-hosted
  // instance as fallback. Bounded retry; null (logged) when it cannot
  // be fetched/parsed.
  Future<Map<String, dynamic>?> _getCharacterFullData(String name) async {
    List<String?> bases = <String?>[env[EnvVar.pathTibiaDataApi], env[EnvVar.pathTibiaDataApiSelfHosted]];
    for (int attempt = 0; attempt < 3; attempt++) {
      if (attempt > 0) await Future<void>.delayed(Duration(seconds: attempt));
      try {
        MyHttpResponse response = await httpClient.get(
          '${bases[attempt == 2 ? 1 : 0]}/character/${name.replaceAll(' ', '%20')}',
        );
        if (!response.success) continue;
        dynamic character = response.dataAsMap['character'];
        if (character is Map<String, dynamic> && character['character'] is Map<String, dynamic>) {
          return character;
        }
        print('Skipping enrich-deaths for $name: unexpected character response shape');
        return null;
      } catch (e) {
        print('Enrich-deaths attempt ${attempt + 1} failed for $name: $e');
      }
    }
    print('Skipping enrich-deaths for $name after 3 attempts');
    return null;
  }

  // Boundary level downs (issue #13): snapshots only contain level 30+
  // characters, so a level-30 character who dies and drops to 29 is absent
  // from today's snapshot and _getEvents never sees them. For each
  // character present yesterday but absent today, check the character on
  // TibiaData and emit a regression+death pair only if they are still on Rookgaard
  // (residence Rookgaard, no vocation) at a lower level than yesterday.
  // Disappearance alone proves nothing: leaving Rookgaard via the Oracle
  // also removes a character from the snapshot. Failures are non-fatal:
  // the character is logged and skipped, never losing the whole run.
  Future<List<Map<String, dynamic>>> _getBoundaryDeaths(Record yesterday, Record today, String date) async {
    _boundaryCheckFailed = false;
    List<Map<String, dynamic>> events = <Map<String, dynamic>>[];
    Set<String?> todayNames = today.list.map((HighscoresEntry e) => e.name).toSet();
    List<HighscoresEntry> disappeared = yesterday.list
        .where((HighscoresEntry y) =>
            y.name != null && y.world?.name != null && y.level is int && y.value is int && !todayNames.contains(y.name))
        .toList();

    // A mass disappearance means today's snapshot is partial (e.g. a world
    // was skipped while loading), not dozens of deaths. Checking every
    // character would hammer TibiaData and still misattribute the cause,
    // so skip the boundary check for that day.
    const int maxBoundaryChecks = 50;
    if (disappeared.length > maxBoundaryChecks) {
      print('Skipping boundary death check: ${disappeared.length} characters disappeared '
          '(over $maxBoundaryChecks), today\'s snapshot is likely partial');
      _boundaryCheckFailed = true;
      return events;
    }

    for (final HighscoresEntry y in disappeared) {
      Map<String, dynamic>? data = await _getCharacterData(y.name!);
      if (data == null) {
        _boundaryCheckFailed = true;
        continue;
      }

      String vocation = (data['vocation'] as String? ?? '').toLowerCase();
      String residence = (data['residence'] as String? ?? '').toLowerCase();
      int? level = (data['level'] as num?)?.toInt();
      bool stillOnRookgaard = residence == 'rookgaard' && (vocation.isEmpty || vocation == 'none');
      if (!stillOnRookgaard || level == null || level >= y.level!) continue;

      // Regression first, then its death: both rows share date and
      // exp_after, and the API orders regression before death on that
      // tie, so the death renders below the level-down entry.
      for (final String type in <String>['regression', 'death']) {
        events.add(<String, dynamic>{
          'character': y.name,
          'world': y.world?.name,
          'type': type,
          'level': type == 'death' ? y.level : level,
          'previous_level': y.level,
          'exp_before': y.value,
          // The character endpoint does not expose current exp and the
          // column is NOT NULL, so store the minimum exp for the new level
          // (a floor; the real value is between this and exp_before).
          'exp_after': _minExpForLevel(level),
          'date': date,
          'death_time': '${date}T00:00:00Z',
        });
      }
    }
    return events;
  }

  // Total experience required to reach [level] in Tibia:
  // 50/3 * (level^3 - 6*level^2 + 17*level - 12).
  int _minExpForLevel(int level) => (50 * (level * level * level - 6 * level * level + 17 * level - 12)) ~/ 3;

  // Character lookup on the self-hosted TibiaData instance, with the same
  // bounded retry pattern as the other ETL loads. Returns the inner
  // character map, or null (logged) when it cannot be fetched/parsed.
  Future<Map<String, dynamic>?> _getCharacterData(String name) async {
    for (int attempt = 0; attempt < 3; attempt++) {
      if (attempt > 0) await Future<void>.delayed(Duration(seconds: attempt));
      try {
        MyHttpResponse response = await httpClient.get(
          '${env[EnvVar.pathTibiaDataApiSelfHosted]}/character/${name.replaceAll(' ', '%20')}',
        );
        if (!response.success) continue;
        dynamic character = response.dataAsMap['character'];
        if (character is Map<String, dynamic> && character['character'] is Map<String, dynamic>) {
          return character['character'] as Map<String, dynamic>;
        }
        print('Skipping boundary check for $name: unexpected character response shape');
        return null;
      } catch (e) {
        print('Boundary check attempt ${attempt + 1} failed for $name: $e');
      }
    }
    print('Skipping boundary check for $name after 3 attempts');
    return null;
  }

  List<Map<String, dynamic>> _getEvents(Record yesterday, Record today, String date) {
    List<Map<String, dynamic>> events = <Map<String, dynamic>>[];

    for (final HighscoresEntry t in today.list) {
      if (!_isValidEventEntry(t, yesterday)) continue;
      HighscoresEntry y = yesterday.list.firstWhere((HighscoresEntry v) => v.name == t.name);

      final int levelToday = t.level!;
      final int levelYesterday = y.level!;
      final int valueToday = t.value!;
      final int valueYesterday = y.value!;

      // Level down emits the regression+death pair (regression first;
      // both share date/exp_after and the API tie-breaks regression
      // before death). Same-level exp drop is a death only. Intraday
      // flicker needs no special case: if the movement reverses, neither
      // row is in the recomputed set and _reconcileEvents deletes the
      // provisional level orphan for today (the death row stays, see
      // _reconcileEvents); historical dates are never
      // reconciled except yesterday's final diff.
      List<String> types;
      if (levelToday > levelYesterday) {
        types = <String>['advancement'];
      } else if (levelToday < levelYesterday) {
        types = <String>['regression', 'death'];
      } else if (valueToday < valueYesterday) {
        types = <String>['death'];
      } else {
        continue;
      }

      for (final String type in types) {
        events.add(<String, dynamic>{
          'character': t.name,
          'world': t.world?.name,
          'type': type,
          // Death rows show the level at death (before the drop); the
          // paired regression row shows the new level. Enrichment later
          // overwrites this with TibiaData's exact level at death.
          'level': type == 'death' ? levelYesterday : levelToday,
          'previous_level': levelYesterday,
          'exp_before': valueYesterday,
          'exp_after': valueToday,
          'date': date,
          'death_time': '${date}T00:00:00Z',
        });
      }
    }

    return events;
  }

  bool _isValidEventEntry(HighscoresEntry t, Record record) {
    if (t.name == null) return false;
    if (t.world?.name == null) return false;
    if (t.level is! int) return false;
    if (t.value is! int) return false;
    if (!record.list.any((HighscoresEntry y) => y.name == t.name)) return false;
    HighscoresEntry y = record.list.firstWhere((HighscoresEntry v) => v.name == t.name);
    if (y.level is! int) return false;
    if (y.value is! int) return false;
    return true;
  }

  Future<Record> _getExpGainRange(String startDate, String endDate) async {
    Record start = await _getExpRecord(startDate);
    Record end = await _getExpRecord(endDate);
    Record result = Record(list: <HighscoresEntry>[]);
    result.list.addAll(_getExpDiff(start, end));
    result.list.sort((HighscoresEntry a, HighscoresEntry b) => (b.value ?? 0).compareTo(a.value ?? 0));
    return result;
  }

  Future<Record> _getWhere(String table, String date) async {
    dynamic response = await databaseClient.from(table).select('data').eq('date', date).single();
    return Record.fromJson(response['data']);
  }

  List<HighscoresEntry> _getExpDiff(Record yesterday, Record today) {
    List<HighscoresEntry> newList = <HighscoresEntry>[];

    for (final HighscoresEntry t in today.list) {
      if (_isValidEntry(t, yesterday)) {
        HighscoresEntry y = yesterday.list.firstWhere((HighscoresEntry v) => v.name == t.name);
        t.value = t.value! - y.value!;
        if (t.value! > 0) newList.add(t);
      }
    }

    return newList;
  }

  bool _isValidEntry(HighscoresEntry t, Record record) {
    if (t.value is! int) return false;
    if (!record.list.any((HighscoresEntry y) => y.name == t.name)) return false;
    return record.list.firstWhere((HighscoresEntry y) => y.name == t.name).value is int;
  }

  void _recordAddMissingRank(Record record) {
    if (record.list.isEmpty) return;
    if (record.list.first.rank != null) return;
    for (HighscoresEntry e in record.list) {
      e.rank = record.list.indexOf(e) + 1;
    }
  }

  Future<void> _saveExpGain(
    String table,
    String date,
    Record data, {
    required bool deleteOlder,
    bool canUpdate = false,
  }) async {
    Map<String, dynamic> values = <String, dynamic>{
      'date': date,
      'world': 'All',
      'data': data.toJson(),
      'timestamp': DT.germany.timeStamp(),
    };
    if (deleteOlder) await databaseClient.from(table).delete().neq('date', date);
    if (canUpdate) return databaseClient.from(table).upsert(values);
    return databaseClient.from(table).insert(values);
  }

  Future<void> _saveExpGainPeriod(String period, String date, Record data) async {
    Map<String, dynamic> values = <String, dynamic>{
      'period': period,
      'date': date,
      'data': data.toJson(),
      'timestamp': DT.germany.timeStamp(),
    };
    await databaseClient.from('exp-gain-period').delete().eq('period', period).neq('date', date);
    return databaseClient.from('exp-gain-period').insert(values);
  }

  Future<bool> _exists(String table, Map<String, Object> query) async {
    // Column pruning: select() would download the whole row including
    // the large `data` JSON blob just to check existence (major
    // Supabase egress driver: onlinetime period checks run every 5 min).
    List<dynamic> response =
        await databaseClient.from(table).select('date').match(query).limit(1);
    return response.isNotEmpty;
  }

  @override
  Future<Response> registerOnlinePlayers(Request request) async {
    try {
      Online onlineNow = await _getOnlineNow();
      if (onlineNow.list.isEmpty) return ApiResponse.noContent();

      await _saveOnlineNow(onlineNow);
      await _saveOnlineTimeToday(await _getOnlineTimeToday(onlineNow));
      await _saveOnlineTimePeriods();

      return ApiResponse.success();
    } catch (e) {
      return ApiResponse.error(e);
    }
  }

  Future<Online> _getOnlineNow() async {
    List<World> worlds = await _getWorlds();
    Online online = Online(list: <OnlineEntry>[]);

    for (World world in worlds) {
      MyHttpResponse response;
      int attempts = 0;

      do {
        if (attempts > 0) {
          await Future<void>.delayed(Duration(seconds: attempts));
        }
        response = await httpClient.get('${env[EnvVar.pathTibiaDataApi]}/world/$world');
        attempts++;
        if (response.success) {
          Online aux = Online.fromJsonTibiaDataAPI(response.dataAsMap);
          aux.list.removeWhere((OnlineEntry e) => e.vocation != 'None' || (e.level ?? 0) < 10);
          for (OnlineEntry e in aux.list) {
            e.world = world.name;
          }
          online.list.addAll(aux.list);
        }
      } while (!response.success && attempts < 5);

      if (!response.success) {
        throw Exception('Failed to fetch online players for world ${world.name} after $attempts attempts');
      }
    }

    online.list.sort((OnlineEntry a, OnlineEntry b) => (b.level ?? 0).compareTo(a.level ?? 0));
    return online;
  }

  Future<dynamic> _saveOnlineNow(Online online) async {
    Map<String, dynamic> values = <String, dynamic>{'data': online.toJson(), 'timestamp': DT.germany.timeStamp()};
    return databaseClient.from('online').update(values).match(<String, Object>{'world': 'All'});
  }

  int _compareTo(OnlineEntry a, OnlineEntry b) {
    if (a.time != b.time) return b.time.compareTo(a.time);
    return (b.level ?? 0).compareTo((a.level ?? 0));
  }

  void _onlineAddMissingRank(Online record) {
    if (record.list.isEmpty) return;
    if (record.list.first.rank != null) return;
    for (OnlineEntry e in record.list) {
      e.rank = record.list.indexOf(e) + 1;
    }
  }

  Future<dynamic> _saveOnlineTimeToday(Online online) async {
    Map<String, dynamic> data = online.toJson();
    if (_onlineCreditBucket != null) data['last_credit_bucket'] = _onlineCreditBucket;
    Map<String, dynamic> values = <String, dynamic>{
      'date': DT.tibia.today(),
      'data': data,
      'timestamp': DT.germany.timeStamp(),
    };
    return databaseClient.from('onlinetime').upsert(values).match(<String, Object>{'date': DT.tibia.today()});
  }

  Future<Online> _getOnlineTimeToday(Online onlineNow) async {
    onlineNow.list.removeWhere((OnlineEntry e) => (e.level ?? 0) < 10);
    // A character must be credited once per poll even if it somehow appears
    // in more than one world's online list.
    Set<String> seen = <String>{};
    onlineNow.list.removeWhere((OnlineEntry e) => !seen.add(e.name ?? ''));
    String today = DT.tibia.today();
    Online? result;
    int? credit;

    // Credit 5 minutes at most once per wall-clock 5-minute bucket. The
    // online job is scheduled every 5 minutes, but duplicate scheduler
    // instances / manual triggers poll more often, and crediting a flat
    // 5 minutes per poll inflated online times roughly in proportion to
    // the extra polls (observed +25 minutes credited in 11 real minutes).
    // The bucket of the last credit is persisted in the stored row; a
    // repeat poll inside the same bucket credits nothing. (redeploy) Concurrent
    // duplicate polls read the same stored row, so the last write wins
    // with a single credit either way.
    final DateTime tibiaBucketNow = DT.tibia.now();
    final int bucket = tibiaBucketNow.hour * 12 + tibiaBucketNow.minute ~/ 5;
    _onlineCreditBucket = bucket;

    // Accumulate in memory between polls instead of re-downloading
    // today's onlinetime blob every 5 minutes. The cached accumulation
    // is written through to Supabase on every poll (see
    // _saveOnlineTimeToday), so a restart or the Tibia-day rollover
    // misses the cache and resumes from the stored row, bucket
    // included. A failed write leaves the cache ahead of the row by
    // at most that poll's credit, which the bucket guard then keeps
    // from being credited twice; the next successful write persists
    // the full accumulation.
    ({String date, Online online, int? bucket})? cached = _onlineTimeCache;
    if (cached != null && cached.date == today) {
      result = cached.online;
      credit = cached.bucket == bucket ? 0 : 5;
    } else {
      List<dynamic> response =
          await databaseClient.from('onlinetime').select('data').eq('date', today);
      if (response.isNotEmpty) {
        Map<String, dynamic> stored = response.first['data'] as Map<String, dynamic>;
        credit = stored['last_credit_bucket'] == bucket ? 0 : 5;
        result = Online.fromJson(stored);
      }
    }

    if (result == null) {
      result = Online(list: onlineNow.list);
    } else {
      for (OnlineEntry now in onlineNow.list) {
        if (result.list.any((OnlineEntry e) => e.name == now.name)) {
          result.list.firstWhere((OnlineEntry e) => e.name == now.name).time += credit!;
          result.list.firstWhere((OnlineEntry e) => e.name == now.name).level = now.level;
        } else {
          if (credit == 0) now.time = 0;
          result.list.add(now);
        }
      }
    }

    // No one can have been online longer than the time since the last server
    // save: the save kicks every player offline. The Tibia day starts at the
    // save (00:00 Tibia time), so the minutes since midnight are the minutes
    // since the save. Clamp the accumulated time so it can never exceed that
    // maximum (pre-save minutes and duplicate polls must not leak in). This
    // also heals already-inflated stored rows on the next poll.
    final DateTime tibiaNow = DT.tibia.now();
    final int minutesSinceServerSave = tibiaNow.hour * 60 + tibiaNow.minute;
    for (final OnlineEntry e in result.list) {
      if (e.time > minutesSinceServerSave) e.time = minutesSinceServerSave;
    }

    result.list.sort(_compareTo);
    _onlineAddMissingRank(result);
    _onlineTimeCache = (date: today, online: result, bucket: bucket);
    return result;
  }

  // Online-time period tables (last 7/30/365 days), derived from ONE
  // range fetch of the onlinetime table instead of the old per-date
  // loop, which downloaded up to 7 + 30 + 365 full `data` blobs once a
  // day. Runs at most once per Tibia day in this process (the guard is
  // keyed by the period row date, yesterday); a restart re-checks the
  // small existence queries and only fetches when a period row is
  // actually missing. A failure part-way leaves the guard unmarked, so
  // the next poll saves only the still-missing periods.
  Future<void> _saveOnlineTimePeriods() async {
    String yesterday = DT.tibia.yesterday();
    if (!_onlinePeriodsGuard.shouldRun(yesterday)) return;

    const Map<String, int> periods = <String, int>{
      'onlinetime-last7days': 7,
      'onlinetime-last30days': 30,
      'onlinetime-last365days': 365,
    };
    List<String> missing = <String>[
      for (final String table in periods.keys)
        if (!await _exists(table, <String, Object>{'date': yesterday})) table,
    ];

    if (missing.isNotEmpty) {
      String today = DT.tibia.today();
      ({String start, String end}) widest = onlinePeriodWindow(today, 365);
      List<dynamic> rows = await databaseClient
          .from('onlinetime')
          .select('date,data')
          .gte('date', widest.start)
          .lte('date', widest.end)
          .order('date', ascending: true);
      List<({String date, Online online})> days = <({String date, Online online})>[
        for (final dynamic row in rows)
          (
            date: row['date'].toString(),
            online: Online.fromJson(row['data'] as Map<String, dynamic>),
          ),
      ];
      for (final String table in missing) {
        Online onlineTime = _aggregateOnlineTimePeriod(days, today, periods[table]!);
        Map<String, dynamic> values = <String, dynamic>{
          'date': yesterday,
          'data': onlineTime.toJson(),
          'timestamp': DT.germany.timeStamp(),
        };
        await databaseClient.from(table).insert(values);
        await databaseClient.from(table).delete().neq('date', yesterday);
      }
    }
    _onlinePeriodsGuard.markDone(yesterday);
  }

  // Sums the fetched days inside the [periodDays] window (see
  // onlinePeriodWindow for the preserved window semantics). Entries
  // are copied before summing: the same fetched days feed all three
  // periods, and mutating them would corrupt the wider periods.
  // Level/world come from the latest day in the window, as before
  // (rows arrive ordered by date).
  Online _aggregateOnlineTimePeriod(
    List<({String date, Online online})> days,
    String today,
    int periodDays,
  ) {
    Map<String?, OnlineEntry> byName = <String?, OnlineEntry>{};
    for (final ({String date, Online online}) day in days) {
      if (!inOnlinePeriodWindow(day.date, today, periodDays)) continue;
      for (final OnlineEntry dayE in day.online.list) {
        OnlineEntry? existing = byName[dayE.name];
        if (existing == null) {
          byName[dayE.name] = OnlineEntry(
            rank: dayE.rank,
            name: dayE.name,
            level: dayE.level,
            vocation: dayE.vocation,
            world: dayE.world,
            time: dayE.time,
            isOnline: dayE.isOnline,
          );
        } else {
          existing.time += dayE.time;
          existing.level = dayE.level;
          existing.world = dayE.world;
        }
      }
    }
    Online result = Online(list: byName.values.toList());
    result.list.sort(_compareTo);
    _onlineAddMissingRank(result);
    return result;
  }

  @override
  Future<Response> rookmaster(Request request) async {
    if (await _exists('rook-master', <String, Object>{'date': DT.tibia.today()})) return ApiResponse.accepted();
    return _getRookMaster('rook-master', 'insert');
  }

  Future<Response> _getRookMaster(String table, String operation) async {
    try {
      Record record = await _calcRookMaster();
      _recordAddMissingRank(record);
      if (record.list.isEmpty) return ApiResponse.noContent();
      await _saveCurrentExp(record, table, operation);
      return ApiResponse.success();
    } catch (e) {
      return ApiResponse.error(e);
    }
  }

  Future<Record> _calcRookMaster() async {
    Record record = await _getLevel();

    Record fistRecord = await _getSkillRecord('fist');
    _addSkill('fist', record, fistRecord);

    Record axeRecord = await _getSkillRecord('axe');
    _addSkill('axe', record, axeRecord);

    Record clubRecord = await _getSkillRecord('club');
    _addSkill('club', record, clubRecord);

    Record swordRecord = await _getSkillRecord('sword');
    _addSkill('sword', record, swordRecord);

    Record distanceRecord = await _getSkillRecord('distance');
    _addSkill('distance', record, distanceRecord);

    Record shieldingRecord = await _getSkillRecord('shielding');
    _addSkill('shielding', record, shieldingRecord);

    Record fishingRecord = await _getSkillRecord('fishing');
    _addSkill('fishing', record, fishingRecord);

    record.list.sort((HighscoresEntry a, HighscoresEntry b) => (b.value ?? 0).compareTo(a.value ?? 0));
    _rookmasterAddMissingRank(record);
    return record;
  }

  Future<Record> _getLevel() async {
    Record record = Record(list: <HighscoresEntry>[]);

    Record? aux;
    int page = 1;
    int i = 0;
    bool retry = false;
    bool loadNext = false;
    late MyHttpResponse response;

    do {
      await Future<void>.delayed(Duration(seconds: 1));
      if (retry) {
        i++;
      } else {
        i = 0;
      }

      aux = null;
      response = await httpClient.get('${env[EnvVar.pathTibiaDataApiSelfHosted]}/highscores/all/experience/none/$page');

      if (response.success) {
        aux = Record.fromJsonExpanded(response.dataAsMap['highscores'] as Map<String, dynamic>);
        record.list.addAll(aux.list);
        page++;
      }

      retry = !response.success && i < 5;
      loadNext = aux?.list.isNotEmpty == true && page <= 20;
    } while (retry || loadNext);

    if (!response.success) {
      throw Exception('Failed to load experience highscores at page $page after ${i + 1} attempts');
    }

    for (HighscoresEntry e in record.list) {
      int position = record.list.indexOf(e) + 1;
      int points = 1000 - (position - 1);
      e.expanded?.experience.position = position;
      e.expanded?.experience.points = points;
      e.value = points;
    }

    return record;
  }

  Future<Record> _getSkillRecord(String skill) async {
    Record record = Record(list: <HighscoresEntry>[]);

    Record? aux;
    int page = 1;
    int i = 0;
    bool retry = false;
    bool loadNext = false;
    late MyHttpResponse response;

    do {
      await Future<void>.delayed(Duration(milliseconds: 500));
      if (retry) {
        i++;
      } else {
        i = 0;
      }

      aux = null;
      response = await httpClient.get(
        '${env[EnvVar.pathTibiaDataApiSelfHosted]}/highscores/all/$skill/none/$page',
      );

      if (response.success) {
        aux = Record.fromJson(response.dataAsMap['highscores'] as Map<String, dynamic>);
        record.list.addAll(aux.list);
        page++;
      }

      retry = !response.success && i < 5;
      loadNext = aux?.list.isNotEmpty == true && page <= 20;
    } while (retry || loadNext);

    if (!response.success) {
      throw Exception('Failed to load $skill highscores at page $page after ${i + 1} attempts');
    }

    return record;
  }

  void _addSkill(String name, Record record, Record skillRecord) {
    for (HighscoresEntry e in record.list) {
      if (skillRecord.list.any((HighscoresEntry se) => se.name == e.name)) {
        int? value = skillRecord.list.firstWhere((HighscoresEntry se) => se.name == e.name).value;
        int? position = skillRecord.list.firstWhere((HighscoresEntry se) => se.name == e.name).rank;
        if (value != null && position != null) {
          int points = 1000 - (position - 1);
          e.expanded?.updateFromJson(
            <String, Map<String, int>>{
              name: <String, int>{
                'value': value,
                'position': position,
                'points': points,
              },
            },
          );
          e.value = (e.value ?? 0) + points;
        }
      }
    }
  }

  int _calcSkillPoints(String name, int? value) {
    Map<String, int> a = <String, int>{
      'fist': 50,
      'axe': 50,
      'club': 50,
      'sword': 50,
      'distance': 25,
      'shielding': 100,
      'fishing': 20,
    };

    Map<String, double> b = <String, double>{
      'fist': 1.5,
      'axe': 2.0,
      'club': 2.0,
      'sword': 2.0,
      'distance': 2.0,
      'shielding': 1.5,
      'fishing': 1.1,
    };

    int c = 10;

    Map<String, int> d = <String, int>{
      'fist': 1800,
      'axe': 1800,
      'club': 1800,
      'sword': 1800,
      'distance': 1000,
      'shielding': 3600,
      'fishing': 1200,
    };

    return ((((pow(b[name]!, (value ?? c) - c) - 1) / (b[name]! - 1)) * a[name]!) / d[name]!).floor();
  }

  @override
  Future<Response> calcSkillPoints(Request request) async {
    try {
      String? name = request.params['name'] ?? '';
      int value = int.tryParse(request.params['value'] ?? '') ?? 0;
      int points = _calcSkillPoints(name, value);
      return ApiResponse.success(data: points);
    } catch (e) {
      return ApiResponse.error(e);
    }
  }

  void _rookmasterAddMissingRank(Record record) {
    for (HighscoresEntry e in record.list) {
      e.rank = record.list.indexOf(e) + 1;
    }
  }

  @override
  Future<Response> bazaar(Request request) async {
    try {
      final Bazaar bazaar = await _scrapeBazaar();
      final Map<String, dynamic> data = bazaar.toJson()
        ..['updated_at'] = DateTime.now().toUtc().toIso8601String();
      await databaseClient.from('bazaar').upsert(<String, dynamic>{
        'world': 'All',
        'data': data,
        'timestamp': DT.germany.timeStamp(),
      }, onConflict: 'world');
      print('ETL bazaar: cached ${bazaar.auctions.length} auctions');
      return ApiResponse.success();
    } catch (e) {
      // Keep the previous cache row: API serves it stale instead of
      // scraping Tibia.com per request (intermittent security block).
      print('ETL bazaar failed, keeping previous cache: $e');
      return ApiResponse.error(e);
    }
  }


  @override
  Future<Response> calendar(Request request) async {
    try {
      final List<Map<String, dynamic>> events = await _scrapeCalendar();
      final Map<String, dynamic> data = <String, dynamic>{
        'events': events,
        'source': 'https://www.tibia.com/news/?subtopic=eventcalendar',
        'updated_at': DateTime.now().toUtc().toIso8601String(),
      };
      await databaseClient.from('event-calendar').upsert(<String, dynamic>{
        'id': 'All',
        'data': data,
        'timestamp': DT.germany.timeStamp(),
      }, onConflict: 'id');
      print('ETL calendar: cached ${events.length} events');
      return ApiResponse.success();
    } catch (e) {
      // Keep the previous cache row: API serves it stale instead of
      // scraping Tibia.com per request (intermittent security block).
      print('ETL calendar failed, keeping previous cache: $e');
      return ApiResponse.error(e);
    }
  }

  /// Official Tibia.com event calendar, previous/current/next Tibia
  /// month merged so periods crossing month/year boundaries keep
  /// their real start/end. TibiaData has no calendar endpoint.
  Future<List<Map<String, dynamic>>> _scrapeCalendar() async {
    final DateTime tibiaNow = DT.tibia.now();
    final List<List<Map<String, dynamic>>> pages =
        <List<Map<String, dynamic>>>[];
    for (final int offset in <int>[-1, 0, 1]) {
      final DateTime month =
          DateTime.utc(tibiaNow.year, tibiaNow.month + offset);
      final WindowController controller = WindowController();
      int? statusCode;
      await controller.openHttp(
        method: 'GET',
        uri: Uri.parse(
          'https://www.tibia.com/news/?subtopic=eventcalendar'
          '&calendarmonth=${month.month}&calendaryear=${month.year}',
        ),
        onRequest: (HttpClientRequest request) {
          request.headers.set(
            HttpHeaders.userAgentHeader,
            'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
            '(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
          );
          request.headers.set(HttpHeaders.acceptLanguageHeader, 'en-US,en;q=0.9');
        },
        onResponse: (HttpClientResponse response) {
          statusCode = response.statusCode;
        },
      );
      if (statusCode != HttpStatus.ok) {
        throw HttpException(
          'Tibia.com event calendar ${month.year}-${month.month} '
          'returned HTTP $statusCode',
        );
      }
      final List<Map<String, dynamic>> page =
          parseEventCalendar(controller.window.document);
      print('calendar scrape ${month.year}-${month.month}: '
          'HTTP $statusCode, ${page.length} events');
      pages.add(page);
    }
    return mergeEventCalendars(pages);
  }

  Future<Bazaar> _scrapeBazaar() async {
    int page = 1;
    final List<dynamic> auctions = <dynamic>[];
    List<dynamic> auxList = <dynamic>[];
    final WindowController controller = WindowController();
    do {
      auxList = <dynamic>[];
      int? statusCode;
      await controller.openHttp(
        method: 'GET',
        uri: Uri.parse(
          'https://www.tibia.com/charactertrade/?subtopic=currentcharactertrades&filter_profession=1&currentpage=$page',
        ),
        onRequest: (HttpClientRequest request) {
          request.headers.set(
            HttpHeaders.userAgentHeader,
            'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
            '(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
          );
          request.headers.set(HttpHeaders.acceptLanguageHeader, 'en-US,en;q=0.9');
        },
        onResponse: (HttpClientResponse response) {
          statusCode = response.statusCode;
        },
      );
      if (statusCode != HttpStatus.ok) {
        throw HttpException(
          'Tibia.com character trades page $page returned HTTP $statusCode',
        );
      }
      auxList.addAll(controller.window.document.querySelectorAll('div.Auction').toList());
      final String? bodyText = controller.window.document.querySelector('body')?.text;
      final RegExpMatch? results = RegExp(r'Results:\s*([\d,]+)').firstMatch(bodyText ?? '');
      print('bazaar scrape page $page: HTTP $statusCode, '
          '${auxList.length} auction cards, results=${results?.group(1) ?? 'unknown'}');
      if (page == 1 && auxList.isEmpty && results == null) {
        throw const HttpException('Tibia.com bazaar: no auction cards and no Results count (security block?)');
      }
      auctions.addAll(auxList);
      page++;
    } while (auctions.length % 25 == 0 && auxList.isNotEmpty);
    final Bazaar bazaar = Bazaar.fromListDivElement(auctions);
    if (auctions.isNotEmpty && bazaar.auctions.isEmpty) {
      throw const FormatException('Tibia.com bazaar: cards found but none parsed');
    }
    return bazaar;
  }
}
