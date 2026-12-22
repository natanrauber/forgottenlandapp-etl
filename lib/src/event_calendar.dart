import 'package:universal_html/html.dart';

/// Parser for the official Tibia.com event calendar
/// (https://www.tibia.com/news/?subtopic=eventcalendar) — the only
/// trusted source for event dates: TibiaData and the official Fansite
/// API have no calendar endpoint (news only / character data only).
///
/// Each calendar cell lists the events present that Tibia day; an
/// asterisk marks the server save an event starts/ends at, so an
/// event shown Dec 23–28 runs between those two server saves. The
/// stored [end] is therefore that ending server-save date: the event
/// is active on Tibia days `start <= day < end`. A null start/end
/// means the event was already/still running at the edge of the
/// fetched months (the ETL fetches previous/current/next month and
/// merges, so this only happens for very long events).
List<Map<String, dynamic>> parseEventCalendar(Document document) {
  final Element? header =
      document.querySelector('div.eventscheduleheaderdateblock');
  final Element? table = document.querySelector('#eventscheduletable');
  if (header == null || table == null) {
    throw const FormatException(
      'Tibia.com event calendar: header/table not found (security block?)',
    );
  }
  final RegExpMatch? headerMatch =
      RegExp(r'([A-Za-z]+)\s+(\d{4})').firstMatch(header.text ?? '');
  final int? headerMonth = _months[headerMatch?.group(1)];
  if (headerMatch == null || headerMonth == null) {
    throw FormatException(
      'Tibia.com event calendar: unparsable header "${header.text}"',
    );
  }
  int month = headerMonth;
  int year = int.parse(headerMatch.group(2)!);

  final Map<String, Map<String, dynamic>> ongoing =
      <String, Map<String, dynamic>>{};
  final List<Map<String, dynamic>> events = <Map<String, dynamic>>[];
  int previousDay = 1;
  bool firstCell = true;

  for (final Element cell in table.querySelectorAll('td')) {
    final int? day =
        int.tryParse(cell.querySelector('div')?.text?.trim() ?? '');
    if (day == null) continue;
    // First cells may belong to the previous month, last cells to
    // the next one (same date tracking as tibiapy's EventSchedule).
    if (firstCell && day > 7) {
      month--;
    } else if (!firstCell && day < previousDay) {
      month++;
    }
    if (month < 1) {
      month = 12;
      year--;
    } else if (month > 12) {
      month = 1;
      year++;
    }
    previousDay = day;
    final DateTime date = DateTime.utc(year, month, day);

    final Map<String, String> today = _eventsInCell(cell);
    for (final MapEntry<String, String> entry in today.entries) {
      final Map<String, dynamic>? known = ongoing[entry.key];
      if (known == null) {
        ongoing[entry.key] = <String, dynamic>{
          'name': entry.key,
          'description': entry.value,
          // Present on the first fetched day: real start unknown.
          'start': firstCell ? null : _iso(date),
          'end': null,
        };
      } else if ((known['description'] as String).isEmpty &&
          entry.value.isNotEmpty) {
        known['description'] = entry.value;
      }
    }
    // Gone today: it ended at yesterday's server save, which is the
    // last day it was shown on the calendar.
    for (final String name in ongoing.keys.toList()) {
      if (!today.containsKey(name)) {
        final Map<String, dynamic> event = ongoing.remove(name)!;
        event['end'] = _iso(date.subtract(const Duration(days: 1)));
        events.add(event);
      }
    }
    firstCell = false;
  }
  events.addAll(ongoing.values);
  if (events.isEmpty) {
    throw const FormatException(
      'Tibia.com event calendar: table found but no events parsed',
    );
  }
  return events;
}

/// Merges the same event seen on overlapping month pages into one
/// period (earliest known start, latest known end).
List<Map<String, dynamic>> mergeEventCalendars(
  List<List<Map<String, dynamic>>> pages,
) {
  final List<Map<String, dynamic>> merged = <Map<String, dynamic>>[];
  for (final Map<String, dynamic> event in pages.expand((p) => p)) {
    final Map<String, dynamic>? known = merged.where((Map<String, dynamic> e) {
      if (e['name'] != event['name']) return false;
      final DateTime? start = _parse(e['start'] as String?);
      final DateTime? end = _parse(e['end'] as String?);
      final DateTime? otherStart = _parse(event['start'] as String?);
      final DateTime? otherEnd = _parse(event['end'] as String?);
      // Overlap or touch (one page ends where the next begins).
      final bool startsBeforeEnd =
          otherStart == null || end == null || !otherStart.isAfter(end);
      final bool endsAfterStart =
          otherEnd == null || start == null || !otherEnd.isBefore(start);
      return startsBeforeEnd && endsAfterStart;
    }).firstOrNull;
    if (known == null) {
      merged.add(Map<String, dynamic>.of(event));
      continue;
    }
    known['start'] =
        _earliest(known['start'] as String?, event['start'] as String?);
    known['end'] = _latest(known['end'] as String?, event['end'] as String?);
    if ((known['description'] as String).isEmpty) {
      known['description'] = event['description'];
    }
  }
  merged.sort((Map<String, dynamic> a, Map<String, dynamic> b) =>
      (a['start'] as String? ?? '').compareTo(b['start'] as String? ?? ''));
  return merged;
}

/// Event name -> description for one day cell, from the helper-div
/// popups (`ActivateHelperDiv($(this), 'title', '<div>name:</div>
/// <div>• description</div>', '')`, pairs of title/content divs).
Map<String, String> _eventsInCell(Element cell) {
  final Map<String, String> events = <String, String>{};
  for (final Element span in cell.querySelectorAll('span.HelperDivIndicator')) {
    final List<String> args = _popupArgs(span.attributes['onmouseover'] ?? '');
    if (args.length < 2) continue;
    final List<String> divs = RegExp(r'<div[^>]*>(.*?)</div>', dotAll: true)
        .allMatches(args[1])
        .map((RegExpMatch m) => _clean(m.group(1)!))
        .where((String text) => text.isNotEmpty)
        .toList();
    for (int i = 0; i + 1 < divs.length; i += 2) {
      events[divs[i].replaceAll(':', '').trim()] =
          divs[i + 1].replaceFirst('• ', '').trim();
    }
    if (divs.isEmpty && args[0].trim().isNotEmpty) {
      events[args[0].replaceAll(':', '').trim()] = '';
    }
  }
  if (events.isNotEmpty) return events;
  // Fallback: visible cell text, one event name per line after the
  // day number, asterisk stripped. No description this way.
  final List<String> lines = (cell.text ?? '')
      .split('\n')
      .map((String line) => line.trim().replaceFirst('*', '').trim())
      .where((String line) => line.isNotEmpty)
      .toList();
  for (final String line in lines.skip(1)) {
    if (int.tryParse(line) == null) events[line] = '';
  }
  return events;
}

/// Quoted arguments of an `ActivateHelperDiv(...)` call, unescaping
/// `\'` inside the single-quoted strings.
List<String> _popupArgs(String onmouseover) {
  final List<String> args = <String>[];
  final RegExp pattern = RegExp(r"'((?:\\.|[^'\\])*)'");
  for (final RegExpMatch match in pattern.allMatches(onmouseover)) {
    args.add(match.group(1)!.replaceAll(r"\'", "'").replaceAll(r'\\', r'\'));
  }
  // First quoted string is the title, second the content; drop the
  // trailing helper-div id argument when present.
  return args.length > 2 ? args.sublist(0, 2) : args;
}

String _clean(String html) => html
    .replaceAll(RegExp(r'<[^>]+>'), ' ')
    .replaceAll('&amp;', '&')
    .replaceAll('&nbsp;', ' ')
    .replaceAll(RegExp(r'\s+'), ' ')
    .trim();

String _iso(DateTime date) => '${date.year.toString().padLeft(4, '0')}-'
    '${date.month.toString().padLeft(2, '0')}-'
    '${date.day.toString().padLeft(2, '0')}';

DateTime? _parse(String? iso) => iso == null ? null : DateTime.parse(iso);

// A null edge only means "unknown on that page"; the overlapping
// page that knows the date wins. Both null stays unknown.
String? _earliest(String? a, String? b) =>
    a == null ? b : (b == null || a.compareTo(b) <= 0 ? a : b);

String? _latest(String? a, String? b) =>
    a == null ? b : (b == null || a.compareTo(b) >= 0 ? a : b);

const Map<String, int> _months = <String, int>{
  'January': 1,
  'February': 2,
  'March': 3,
  'April': 4,
  'May': 5,
  'June': 6,
  'July': 7,
  'August': 8,
  'September': 9,
  'October': 10,
  'November': 11,
  'December': 12,
};
