using System;
using RRC.Abstractions;

namespace RRC.Student;

public sealed class HvalRequestPolicy : IRequestPolicy
{
    const int HealthWindow = 20;    //окно оценки канала
    const int LatencyWindow = 200;   //окно задержек успешных попыток
    const int MinSamples = 20;    //стартовая пауза
    const double TimeoutPct = 0.95;
    const double TimeoutMargin = 1.5;
    const int MaxAttempts = 4;
    const double RetryRatio = 0.2;
    const double RetryBurst = 10;
    const double InitialTimeoutMs = 200;

    bool[] _health = new bool[HealthWindow];
    double[] _lat = new double[LatencyWindow];
    double[] _sorted = new double[LatencyWindow];
    int _hPos, _hCount, _lPos, _lCount, _sinceSort;
    double _p50 = double.NaN, _pT = double.NaN;
    double _tokens = RetryBurst;
    int _attemptBase = int.MaxValue;

    public TimeSpan GetTimeout(RequestContext context, Random random)
        => TimeSpan.FromMilliseconds(TimeoutMs());

    public RetryDecision OnResult(RequestObservation o, Random random)
    {
        bool ok = o.Outcome == RequestOutcome.Success;
        _attemptBase = Math.Min(_attemptBase, o.Attempt);
        int attempt = o.Attempt - _attemptBase + 1;   //1 = первая попытка
        if (attempt == 1) _tokens = Math.Min(RetryBurst, _tokens + RetryRatio);

        PushHealth(ok);
        if (ok) { AddLatency(o.Elapsed.TotalMilliseconds); return RetryDecision.NoRetry(); }

        //защита от перегруза
        if (attempt >= MaxAttempts || _tokens < 1) return RetryDecision.NoRetry();
        _tokens -= 1;

        //учёт повторяющихся неуспехов
        double baseMs = double.IsNaN(_p50) ? InitialTimeoutMs / 4 : _p50 / 2;
        double d = baseMs * (1 << (attempt - 1)) * (1 + 4 * Pressure());
        d = Math.Min(d, 4 * TimeoutMs());
        d *= 0.5 + 0.5 * random.NextDouble();
        return RetryDecision.RetryAfter(TimeSpan.FromMilliseconds(d));
    }

    //p95 успешных * запас, растяжение пропорционально неуспехам
    double TimeoutMs() =>
        _lCount < MinSamples ? InitialTimeoutMs : _pT * TimeoutMargin * (1 + FailRate());

    void AddLatency(double ms)
    {
        _lat[_lPos] = ms;
        _lPos = (_lPos + 1) % LatencyWindow;
        if (_lCount < LatencyWindow) _lCount++;

        //пересортировка раз в 10 замеров
        if (_lCount < MinSamples || (++_sinceSort < 10 && !double.IsNaN(_pT))) return;
        _sinceSort = 0;
        Array.Copy(_lat, _sorted, _lCount);
        Array.Sort(_sorted, 0, _lCount);
        _p50 = _sorted[_lCount / 2];
        _pT = _sorted[Math.Min(_lCount - 1, (int)(TimeoutPct * _lCount))];
    }

    void PushHealth(bool ok)
    {
        _health[_hPos] = ok;
        _hPos = (_hPos + 1) % HealthWindow;
        if (_hCount < HealthWindow) _hCount++;
    }

    //увеличение веса повторяющихся
    double Pressure()
    {
        if (_hCount == 0) return 0;
        int start = (_hPos - _hCount + HealthWindow) % HealthWindow, run = 0;
        double s = 0;
        for (int i = 0; i < _hCount; i++)
        {
            if (!_health[(start + i) % HealthWindow]) { run++; continue; }
            s += run * run; run = 0;
        }
        s += run * run;
        return Math.Min(1.0, s / _hCount);
    }

    double FailRate()
    {
        if (_hCount == 0) return 0;
        int f = 0;
        for (int i = 0; i < _hCount; i++) if (!_health[i]) f++;
        return (double)f / _hCount;
    }
}