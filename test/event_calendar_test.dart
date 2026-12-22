import 'package:forgottenlandapp_etl/src/event_calendar.dart';
import 'package:test/test.dart';
import 'package:universal_html/parsing.dart';

String _cell(int day, [String event = '']) => '''
<td><div>$day</div>${event.isEmpty ? '' : '''
<div><span class="HelperDivIndicator" onmouseover="ActivateHelperDiv(\$(this), '$event', '<div>$event:</div><div>• Double experience and skill.</div>', '');"></span>*$event</div>'''}</td>''';

void main() {
  test('parses start/end server-save dates and description', () {
    final document = parseHtmlDocument('''
      <div class="eventscheduleheaderdateblock">January 2027</div>
      <table id="eventscheduletable"><tr>
        ${_cell(31)}${_cell(1, 'XP/Skill Event')}${_cell(2, 'XP/Skill Event')}
        ${_cell(3, 'XP/Skill Event')}${_cell(4)}
      </tr></table>''');
    final List<Map<String, dynamic>> events = parseEventCalendar(document);
    expect(events, hasLength(1));
    expect(events.single['name'], 'XP/Skill Event');
    expect(events.single['description'], 'Double experience and skill.');
    expect(events.single['start'], '2027-01-01');
    // Shown through Jan 3: ends at the Jan 3 server save.
    expect(events.single['end'], '2027-01-03');
  });

  test('merges overlapping month pages, unknown edge stays unknown', () {
    final List<Map<String, dynamic>> merged = mergeEventCalendars(
      <List<Map<String, dynamic>>>[
        <Map<String, dynamic>>[
          <String, dynamic>{
            'name': 'Winterlight Solstice',
            'description': '',
            'start': '2026-12-22',
            'end': null,
          },
        ],
        <Map<String, dynamic>>[
          <String, dynamic>{
            'name': 'Winterlight Solstice',
            'description': 'The Percht Queen awakens.',
            'start': null,
            'end': '2027-01-10',
          },
        ],
      ],
    );
    expect(merged, hasLength(1));
    expect(merged.single['start'], '2026-12-22');
    expect(merged.single['end'], '2027-01-10');
    expect(merged.single['description'], 'The Percht Queen awakens.');
  });

  test('missing table (security block) throws, keeping old cache', () {
    expect(
      () => parseEventCalendar(parseHtmlDocument('<html>Just a moment</html>')),
      throwsFormatException,
    );
  });
}
