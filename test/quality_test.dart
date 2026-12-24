import 'package:flutter_test/flutter_test.dart';
import 'package:fomartc/src/quality.dart';

void main() {
  final levels = buildLevels(600);
  var now = 0;
  late QualityState s;

  QualitySample sample({double? kbps, double? sent, double loss = 0, double rtt = 0.1}) => QualitySample(
        now: now += 2000,
        availableOutgoingBps: kbps == null ? null : kbps * 1000,
        sendBps: sent == null ? null : sent * 1000,
        lossFraction: loss,
        rttSeconds: rtt,
      );
  QualitySample good() => sample(kbps: 2000);
  QualitySample lossy() => sample(kbps: 2000, loss: 0.2, rtt: 0.3);
  QualitySample thin(double kbps) => sample(kbps: kbps, loss: 0.01, rtt: 0.2);

  void run(int n, QualitySample Function() next, [int minLevel = 0]) {
    for (var i = 0; i < n; i++) {
      s = nextQuality(s, next(), levels, minLevel);
    }
  }

  /// Nombre d'échantillons jusqu'au prochain changement de niveau.
  int untilChange(QualitySample Function() next) {
    final level = s.level;
    var n = 0;
    while (s.level == level && n < 200) {
      run(1, next);
      n++;
    }
    return n;
  }

  QualityLevelName name() => levels[s.level].name;
  setUp(() => s = const QualityState(level: 0));

  test('descend avec le débit, sans réagir à un seul mauvais échantillon', () {
    run(4, () => thin(100));
    expect(name(), QualityLevelName.good, reason: 'montée en débit du démarrage');
    run(2, () => thin(250));
    expect(name(), QualityLevelName.reduced);
    run(1, () => thin(250));
    expect(name(), QualityLevelName.reduced);
    run(6, () => thin(150));
    expect(name(), QualityLevelName.low);
  });

  test('audio seul, essais espacés, puis retour à la bonne qualité', () {
    run(20, lossy);
    while (name() != QualityLevelName.audioOnly) {
      run(1, lossy);
    }
    s = QualityState(level: 3, audioOnlySince: now);
    untilChange(lossy);
    expect(name(), QualityLevelName.low);
    expect(s.probing, isTrue);
    expect(now - s.audioOnlySince, 20000);
    untilChange(lossy);
    expect(name(), QualityLevelName.audioOnly);
    expect(s.probeDelayMs, 40000);
    final since = s.audioOnlySince;
    untilChange(lossy);
    expect(now - since, 40000);
    expect(untilChange(good), 7, reason: 'remonte après 14 s de bon réseau');
    expect(name(), QualityLevelName.reduced);
    untilChange(good);
    expect(name(), QualityLevelName.good);
  });

  test('profil low plafonné à reduced', () {
    s = const QualityState(level: 2);
    run(60, good, 1);
    expect(name(), QualityLevelName.reduced);
  });

  test('descend si la latence dépasse 1 s', () {
    run(4, good);
    run(2, () => sample(loss: 0.05, rtt: 1.5));
    expect(name(), QualityLevelName.reduced);
  });

  test('une image fixe ne dégrade pas la qualité, un vrai manque de débit si', () {
    run(12, () => sample(kbps: 200, sent: 20));
    expect(name(), QualityLevelName.good);
    s = const QualityState(level: 0);
    run(14, () => sample(kbps: 200, sent: 190, loss: 0.01));
    expect(name(), QualityLevelName.low);
  });

  test('Opus : réparation des pertes et silences économiques', () {
    const sdp = 'v=0\r\na=rtpmap:111 opus/48000/2\r\na=fmtp:111 minptime=10;useinbandfec=0\r\n';
    expect(tuneOpusSdp(sdp, dtx: true), contains('a=fmtp:111 minptime=10;useinbandfec=1;usedtx=1\r\n'));
    expect(
      tuneOpusSdp('a=rtpmap:111 opus/48000/2\r\n', dtx: false),
      'a=rtpmap:111 opus/48000/2\r\na=fmtp:111 useinbandfec=1\r\n',
    );
  });
}
