import 'dart:io';

import 'package:dotenv/dotenv.dart';
import 'package:forgottenlandapp_adapters/adapters.dart';
import 'package:forgottenlandapp_utils/utils.dart';
import 'package:shelf/shelf.dart';
import 'package:shelf/shelf_io.dart';
import 'package:shelf_cors_headers/shelf_cors_headers.dart';
import 'package:shelf_router/shelf_router.dart';

import '../lib/src/etl.dart';
import '../lib/src/scheduler.dart';

final List<EnvVar> _required = <EnvVar>[
  EnvVar.databaseKey,
  EnvVar.databaseUrl,
  EnvVar.pathTibiaDataApi,
  EnvVar.pathTibiaDataApiSelfHosted,
];
late final Env _env;
late final IDatabaseClient _databaseClient;
final IHttpClient _httpClient = MyDioClient();

Future<void> _loadEnv() async {
  Map<String, String> localMap = <String, String>{}
    ..addAll(Platform.environment);
  final DotEnv dotEnv = DotEnv();
  dotEnv.load();
  // ignore: invalid_use_of_visible_for_testing_member
  localMap.addAll(dotEnv.map);
  _env = Env(env: localMap, required: _required);
}

late final ETL _etl;

// Configure routes.
final Router _router = Router()
  ..get('/exprecord', (Request r) => _etl.expRecord(r))
  ..get('/currentexp', (Request r) => _etl.currentExp(r))
  ..get('/expgain+today', (Request r) => _etl.expGainedToday(r))
  ..get('/expgain+yesterday', (Request r) => _etl.expGainedYesterday(r))
  ..get('/expgain+last7days', (Request r) => _etl.expGainedLast7Days(r))
  ..get('/expgain+last30days', (Request r) => _etl.expGainedLast30Days(r))
  ..get('/expgain+last365days', (Request r) => _etl.expGainedLast365Days(r))
  ..get('/online', (Request r) => _etl.registerOnlinePlayers(r))
  ..get('/rookmaster', (Request r) => _etl.rookmaster(r))
  ..get('/bazaar', (Request r) => _etl.bazaar(r))
  ..get('/calendar', (Request r) => _etl.calendar(r))
  ..get('/events', (Request r) => _etl.events(r))
  ..get('/events/backfill/<days>', (Request r) => _etl.eventsBackfill(r))
  ..get('/events/enrich-deaths', (Request r) => _etl.eventsEnrichDeaths(r))
  ..get('/skill/<name>/<value>', (Request r) => _etl.calcSkillPoints(r));

Request _jobRequest(String path) =>
    Request('GET', Uri.parse('http://localhost$path'));

void main(List<String> args) async {
  await _loadEnv();
  _databaseClient = MySupabaseClient(
    databaseUrl: _env[EnvVar.databaseUrl]!,
    databaseKey: _env[EnvVar.databaseKey]!,
  );
  _etl = ETL(_env, _databaseClient, _httpClient);

  // Internal scheduler replaces the separate Cron Scheduler service
  // (cost). Off by default: enable only after stopping that service,
  // with exactly 1 ETL replica, or jobs would run twice.
  if (Platform.environment['ENABLE_INTERNAL_SCHEDULER'] == 'true') {
    InternalScheduler(<String, Future<void> Function()>{
      'online': () async => _etl.registerOnlinePlayers(_jobRequest('/online')),
      'exp-record': () async => _etl.expRecord(_jobRequest('/exprecord')),
      'current-exp': () async => _etl.currentExp(_jobRequest('/currentexp')),
      'expgain+today': () async =>
          _etl.expGainedToday(_jobRequest('/expgain+today')),
      'expgain+yesterday': () async =>
          _etl.expGainedYesterday(_jobRequest('/expgain+yesterday')),
      'expgain+last7days': () async =>
          _etl.expGainedLast7Days(_jobRequest('/expgain+last7days')),
      'expgain+last30days': () async =>
          _etl.expGainedLast30Days(_jobRequest('/expgain+last30days')),
      'expgain+last365days': () async =>
          _etl.expGainedLast365Days(_jobRequest('/expgain+last365days')),
      'events': () async => _etl.events(_jobRequest('/events')),
      'rookmaster': () async => _etl.rookmaster(_jobRequest('/rookmaster')),
      'bazaar': () async => _etl.bazaar(_jobRequest('/bazaar')),
      'calendar': () async => _etl.calendar(_jobRequest('/calendar')),
    }).start();
  } else {
    print(
        '[scheduler] internal scheduler disabled (ENABLE_INTERNAL_SCHEDULER != true)');
  }

  // Use any available host or container IP (usually `0.0.0.0`).
  final InternetAddress ip = InternetAddress.anyIPv4;

  // Configure a pipeline that logs requests.
  final Handler handler = Pipeline()
      .addMiddleware(corsHeaders())
      .addMiddleware(logRequests())
      .addHandler(_router.call);

  // For running in containers, we respect the PORT environment variable.
  final int port = int.parse(Platform.environment['PORT'] ?? '8080');
  final HttpServer server = await serve(handler, ip, port);
  print('Server listening on port ${server.port}');
}
