import 'dart:math';

/// Adapts video quality to the network (unstable 3G/4G).
///
/// Pure logic: give it a statistics sample about every 2 s and it returns the level
/// to apply. Fast way down (2 bad samples), careful way up (5 good ones), and
/// periodic attempts from audio-only mode.
enum QualityLevelName { good, reduced, low, audioOnly }

class QualityLevel {
  const QualityLevel(this.name, this.maxKbps, this.scaleDown, {this.videoActive = true});

  final QualityLevelName name;

  /// Maximum video bitrate (kbit/s); 0 = video off.
  final int maxKbps;

  /// Capture resolution divisor (1 = full, 2 = half...).
  final double scaleDown;
  final bool videoActive;
}

List<QualityLevel> buildLevels(int maxVideoKbps) => [
      QualityLevel(QualityLevelName.good, maxVideoKbps, 1),
      QualityLevel(QualityLevelName.reduced, min(300, maxVideoKbps), 2),
      QualityLevel(QualityLevelName.low, min(120, maxVideoKbps), 4),
      const QualityLevel(QualityLevelName.audioOnly, 0, 4, videoActive: false),
    ];

class QualitySample {
  const QualitySample({
    required this.now,
    this.availableOutgoingBps,
    this.sendBps,
    this.lossFraction,
    this.rttSeconds,
  });

  /// Timestamp (ms).
  final int now;

  /// Estimated available uplink bitrate (bit/s).
  final double? availableOutgoingBps;

  /// Video bitrate actually sent (bit/s).
  final double? sendBps;

  /// Loss on the receiver side (0..1), from RTCP reports.
  final double? lossFraction;
  final double? rttSeconds;
}

class QualityState {
  const QualityState({
    required this.level,
    this.badCount = 0,
    this.goodCount = 0,
    this.settle = _startupSettleSamples,
    this.audioOnlySince = 0,
    this.probeDelayMs = _probeMinMs,
    this.probing = false,
  });

  final int level;
  final int badCount;
  final int goodCount;

  /// Samples to ignore right after a change (while the bitrate settles).
  final int settle;

  /// Since when we have been audio only (ms).
  final int audioOnlySince;

  /// Wait before the next attempt to bring video back (ms), doubled on each failure.
  final int probeDelayMs;

  /// True during an attempt to bring video back from audio only.
  final bool probing;

  QualityState copyWith({
    int? level,
    int? badCount,
    int? goodCount,
    int? settle,
    int? audioOnlySince,
    int? probeDelayMs,
    bool? probing,
  }) =>
      QualityState(
        level: level ?? this.level,
        badCount: badCount ?? this.badCount,
        goodCount: goodCount ?? this.goodCount,
        settle: settle ?? this.settle,
        audioOnlySince: audioOnlySince ?? this.audioOnlySince,
        probeDelayMs: probeDelayMs ?? this.probeDelayMs,
        probing: probing ?? this.probing,
      );
}

const _lossBad = 0.1;
const _lossGood = 0.03;
const _rttBad = 1.0;
const _rttGood = 0.5;
const _badSamples = 2;
const _goodSamples = 5;
const _settleSamples = 2;

/// At startup, the bitrate estimate takes a few seconds to ramp up: wait.
const _startupSettleSamples = 4;
const _probeMinMs = 20000;
const _probeMaxMs = 120000;

/// Computes the next state. [minLevel] caps the best quality allowed.
QualityState nextQuality(QualityState s, QualitySample sample, List<QualityLevel> levels, [int minLevel = 0]) {
  final audioOnly = levels.length - 1;

  if (s.level == audioOnly) {
    if (sample.now - s.audioOnlySince < s.probeDelayMs) return s;
    return s.copyWith(level: audioOnly - 1, probing: true, settle: _settleSamples, badCount: 0, goodCount: 0);
  }
  if (s.settle > 0) return s.copyWith(settle: s.settle - 1);

  final loss = sample.lossFraction ?? 0;
  final rtt = sample.rttSeconds ?? 0;
  final avail = sample.availableOutgoingBps;
  final sent = sample.sendBps;

  // Low bitrate only counts when we are really limited by the network: a still image
  // sends little, and the estimate stays low although the network is not to blame.
  final tooSlow = avail != null &&
      (sent == null || sent >= avail * 0.6) &&
      avail < levels[s.level].maxKbps * 1000 * 0.7;
  final bad = loss > _lossBad || rtt > _rttBad || tooSlow;
  final good = s.level > minLevel &&
      loss < _lossGood &&
      rtt < _rttGood &&
      avail != null &&
      avail > levels[s.level - 1].maxKbps * 1000 * 1.3;
  final badCount = bad ? s.badCount + 1 : 0;
  final goodCount = good ? s.goodCount + 1 : 0;

  if (badCount >= _badSamples) {
    final down = min(s.level + 1, audioOnly);
    return s.copyWith(
      level: down,
      badCount: 0,
      goodCount: 0,
      settle: _settleSamples,
      audioOnlySince: down == audioOnly ? sample.now : null,
      probeDelayMs: s.probing && down == audioOnly ? min(s.probeDelayMs * 2, _probeMaxMs) : null,
      probing: false,
    );
  }
  if (goodCount >= _goodSamples) {
    return s.copyWith(
      level: s.level - 1,
      badCount: 0,
      goodCount: 0,
      settle: _settleSamples,
      probing: false,
      probeDelayMs: _probeMinMs,
    );
  }
  // An attempt that holds is no longer treated as an attempt.
  return s.copyWith(badCount: badCount, goodCount: goodCount, probing: s.probing && goodCount == 0);
}

/// Adds `useinbandfec=1` to Opus (audio survives packet loss) and, if requested,
/// `usedtx=1` (sends almost nothing during silences).
String tuneOpusSdp(String sdp, {required bool dtx}) {
  final match = RegExp(r'^a=rtpmap:(\d+) opus/48000[^\r\n]*', multiLine: true, caseSensitive: false).firstMatch(sdp);
  if (match == null) return sdp;
  final pt = match[1];
  final wanted = {'useinbandfec': '1', if (dtx) 'usedtx': '1'};
  String line(Map<String, String> params) =>
      'a=fmtp:$pt ${params.entries.map((e) => e.value.isEmpty ? e.key : '${e.key}=${e.value}').join(';')}';

  final existing = RegExp('^a=fmtp:$pt ([^\\r\\n]*)', multiLine: true).firstMatch(sdp);
  if (existing == null) return sdp.replaceRange(match.end, match.end, '\r\n${line(wanted)}');
  final params = <String, String>{};
  for (final pair in existing[1]!.split(';')) {
    final [key, ...value] = pair.trim().split('=');
    if (key.isNotEmpty) params[key] = value.join('=');
  }
  return sdp.replaceRange(existing.start, existing.end, line({...params, ...wanted}));
}
