import 'dart:convert';
import 'dart:io';

import 'package:broadcast_queue_shim_for_ndk/broadcast_queue_shim_for_ndk.dart';
import 'package:ndk/ndk.dart';
import 'package:ndk/shared/nips/nip01/bip340.dart';
import 'package:sembast/sembast_memory.dart';
import 'package:test/test.dart';

/// Accepts every event, but only opens its websockets after [openAfter].
Future<HttpServer> _startSlowRelay(Duration openAfter) async {
  final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
  server.listen((request) async {
    await Future.delayed(openAfter);
    final socket = await WebSocketTransformer.upgrade(request);
    socket.listen((data) {
      final message = jsonDecode(data as String) as List;
      if (message.first != 'EVENT') return;
      socket.add(jsonEncode(['OK', (message[1] as Map)['id'], true, '']));
    });
  });
  return server;
}

void main() {
  test('delivers on the first attempt to a relay slow to open', () async {
    final relay = await _startSlowRelay(const Duration(milliseconds: 2500));
    addTearDown(() => relay.close(force: true));

    final ndk = Ndk(
      NdkConfig(
        eventVerifier: Bip340EventVerifier(),
        cache: MemCacheManager(),
        bootstrapRelays: [],
      ),
    );
    addTearDown(ndk.destroy);
    final key = Bip340.generatePrivateKey();
    ndk.accounts.loginPrivateKey(
      pubkey: key.publicKey,
      privkey: key.privateKey!,
    );

    final outbox = OfflineBroadcast.withNdk(
      ndk,
      db: await newDatabaseFactoryMemory().openDatabase('with_ndk.db'),
    );
    addTearDown(outbox.dispose);

    final event = await ndk.accounts.sign(
      Nip01Event(pubKey: key.publicKey, kind: 1, tags: [], content: 'hello'),
    );
    final url = 'ws://127.0.0.1:${relay.port}';
    final attempted = outbox
        .watch(event.id)
        .firstWhere((record) => record != null && record.attempts > 0);
    await outbox.broadcast(event, relaySet: UrlSet.explicit([url]));

    final record = (await attempted)!;
    expect(record.lastErrors, isEmpty);
    expect(record.status, BroadcastStatus.delivered);
    expect(record.attempts, 1);
  });
}
