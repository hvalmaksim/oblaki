using SPS.Abstractions;

namespace SPS.Student;

// Стратегия для Lab2 (Service Profit Simulator).
// Все вспомогательные классы, включая RPC-политику из Lab1, лежат в этом файле.
public sealed class HvalSystemPolicy : ISystemPolicy
{
    // ---------- Параметры (не подогнаны под одно число, а выбраны из устройства системы) ----------
    private const double CacheSafetySeconds = 0.010;     // запас свежести: доставка из кэша идёт ~2 мс
    private const double MetadataPatienceMax = 1.5;       // верхние границы терпения из README
    private const double PreviewPatienceMax = 3.0;
    private const double GeneratePatienceMin = 15.0;
    private const double GeneratePatienceMax = 60.0;      // общий диапазон README (в открытом 35)
    private const double GeneratePrior = 40.0;            // до этого возраста задание планируем как «скорее живое»
    private const double WorkerHeartbeatStale = 1.3;      // 2.5 интервала heartbeat
    private static TimeSpan JoinFetchMaxAge = TimeSpan.FromSeconds(1.0);

    private AdaptiveRequestPolicy rpc = new();
    public IRequestPolicy RpcPolicy => rpc;

    // Серии неудач по каждому API (для выбора эндпоинта при повторе).
    private Dictionary<long, (int Streak, TimeSpan At)> endpointFails = new();

    private SystemSettings? settings;
    private int surplusStreak;
    private const int ScaleDownDelaySeconds = 2;

    // Популярность ключей (экспоненциально затухающий счётчик) — для вытеснения из кэша.
    private Dictionary<string, double> keyScore = new(StringComparer.Ordinal);
    private Dictionary<string, TimeSpan> keyScoreAt = new(StringComparer.Ordinal);
    private Dictionary<RequestKind, double> maxDataAge = new();

    // Наблюдения за экземплярами.
    private Dictionary<long, TimeSpan> workerHeartbeat = new();
    private Dictionary<long, TimeSpan> probeAliveAt = new();     // проба вернула не Timeout
    private Dictionary<long, TimeSpan> probeDeadAt = new();      // проба вернула Timeout
    private Dictionary<long, TimeSpan> blockedAt = new();
    private HashSet<long> stopped = new();
    private Dictionary<long, TimeSpan> readyAt = new();

    // Для повторов: на какой API ходила последняя попытка запроса.
    private Dictionary<long, long> lastEndpointOfRequest = new();

    // Оценка спроса на воркеров: (время, оценка работы) поступивших Generate.
    private Queue<(TimeSpan At, double Work)> generateArrivals = new();
    private Dictionary<long, RequestInfo> requests = new();


    // ---------------------------------------------------------------- бюджет обработки
    public TimeSpan? GetProcessingBudget(RequestInfo request, Random random)
    {
        requests[request.Id] = request;
        if (request.Kind == RequestKind.Generate)
            generateArrivals.Enqueue((request.CreatedAt, request.EstimatedWorkSeconds));
        // После максимального терпения клиент гарантированно ушёл — не тратим базу и серверы.
        return request.Kind switch
        {
            RequestKind.Metadata => TimeSpan.FromSeconds(MetadataPatienceMax),
            RequestKind.Preview => TimeSpan.FromSeconds(PreviewPatienceMax),
            _ => TimeSpan.FromSeconds(GeneratePatienceMax)
        };
    }

    // ---------------------------------------------------------------- кэш
    public CacheReadDecision OnCacheRead(CacheReadContext context, Random random)
    {
        var req = context.Request;
        Touch(req.ResourceKey, context.Now);
        double age = req.MaxDataAge.TotalSeconds;
        if (!maxDataAge.TryGetValue(req.Kind, out var known) || age > known) maxDataAge[req.Kind] = age;

        // 1) Запись есть и будет достаточно свежей в момент доставки этому клиенту.
        if (context.Entry is { } entry &&
            (context.Now - entry.SourceObservedAt).TotalSeconds + CacheSafetySeconds <= age)
            return CacheReadDecision.ServeCached();

        // 2) Идёт загрузка — её результат прочитан «сейчас», значит свежий. Берём самую новую.
        FetchInfo? best = null;
        foreach (var f in context.PendingFetches)
            if (context.Now - f.StartedAt <= JoinFetchMaxAge && (best == null || f.StartedAt > best.StartedAt))
                best = f;
        if (best != null) return CacheReadDecision.JoinFetch(best.Id);

        // 3) Новая загрузка. Для Metadata SelectEndpoint не вызывается, поэтому тип RPC запоминаем здесь.
        if (req.Kind == RequestKind.Metadata) rpc.ExpectKind(req.Kind);
        return CacheReadDecision.StartFetch();
    }

    public CacheWriteDecision OnCacheFill(CacheFillContext context, Random random)
    {
        var value = context.Value;
        var kind = value.Key.StartsWith("Preview", StringComparison.Ordinal) ? RequestKind.Preview : RequestKind.Metadata;
        double maxAge = maxDataAge.GetValueOrDefault(kind, kind == RequestKind.Preview ? 5 : 2);
        double ttl = maxAge - (context.Now - value.SourceObservedAt).TotalSeconds;
        if (ttl <= 0.05) return CacheWriteDecision.Skip();

        long used = 0;
        foreach (var e in context.Entries) if (e.Key != value.Key) used += e.SizeBytes;
        long free = context.CapacityBytes - used;
        if (value.SizeBytes > context.CapacityBytes) return CacheWriteDecision.Skip();

        var evict = new List<string>();
        if (free < value.SizeBytes)
        {
            // Ценность записи = популярность ключа на байт; просроченные/почти бесполезные — первыми.
            double newValue = Score(value.Key, context.Now) / value.SizeBytes;
            var candidates = context.Entries.Where(e => e.Key != value.Key)
                .Select(e => (Entry: e, Value: (e.ExpiresAt - context.Now).TotalSeconds < 0.1 ? -1 : Score(e.Key, context.Now) / e.SizeBytes))
                .OrderBy(x => x.Value).ToList();
            foreach (var c in candidates)
            {
                if (free >= value.SizeBytes) break;
                if (c.Value >= newValue) return CacheWriteDecision.Skip(); // новое значение ценнее не стало
                evict.Add(c.Entry.Key);
                free += c.Entry.SizeBytes;
            }
            if (free < value.SizeBytes) return CacheWriteDecision.Skip();
        }
        return CacheWriteDecision.Retain(TimeSpan.FromSeconds(ttl), evict.ToArray());
    }

    private void Touch(string key, TimeSpan now)
    {
        keyScore[key] = Score(key, now) + 1;
        keyScoreAt[key] = now;
    }

    private double Score(string key, TimeSpan now)
    {
        if (!keyScore.TryGetValue(key, out var s)) return 0;
        double dt = (now - keyScoreAt[key]).TotalSeconds;
        return s * Math.Exp(-dt / 10.0); // полураспад ~7 с: популярность ключей меняется по фазам
    }

    // ---------------------------------------------------------------- выбор API
    public EndpointSelectionDecision? SelectEndpoint(RoutingContext context, Random random)
    {
        var req = context.Request;
        double age = (context.Now - req.CreatedAt).TotalSeconds;
        double limit = req.Kind == RequestKind.Preview ? PreviewPatienceMax : GeneratePatienceMax;
        rpc.ClearExpected();
        if (age >= limit) return EndpointSelectionDecision.Reject();
        if (context.Endpoints.Count == 0) return null; // подождать до следующего ревью

        lastEndpointOfRequest.TryGetValue(req.Id, out var previous);
        EndpointInfo? best = null;
        double bestScore = double.MaxValue;
        foreach (var e in context.Endpoints)
        {
            // Ожидаемая загрузка на единицу скорости; повтор уводим с того API, где была неудача.
            double score = (e.OutstandingCalls + 1.0) / (e.Slots * e.Speed);
            if (context.Attempt > 1 && e.Id == previous && context.Endpoints.Count > 1) score += 100;
            score += EndpointPenalty(e.Id, context.Now);
            if (score < bestScore) { bestScore = score; best = e; }
        }
        rpc.ExpectKind(req.Kind);
        return EndpointSelectionDecision.Assign(best!.Id);
    }

    // ---------------------------------------------------------------- здоровье экземпляров
    public EndpointDecision ReviewEndpoint(EndpointContext context, Random random)
    {
        var e = context.Endpoint;
        var now = context.Now;
        if (e.State == InstanceState.Draining) return EndpointDecision.Allow();
        readyAt.TryAdd(e.Id, now);

        return e.Role == InstanceRole.Api ? ReviewApi(context) : ReviewWorker(context);
    }

    private EndpointDecision ReviewApi(EndpointContext context)
    {
        var e = context.Endpoint;
        var now = context.Now;
        var results = context.RecentResults;

        if (e.Mode != EndpointMode.AllowTraffic)
        {
            var since = blockedAt.GetValueOrDefault(e.Id, now);
            // Открываем после успешной пробы, сделанной уже после блокировки.
            for (int i = results.Count - 1; i >= 0; i--)
            {
                var r = results[i];
                if (r.Time <= since) break;
                if (r.IsProbe && r.Outcome == RequestOutcome.Success) { blockedAt.Remove(e.Id); return EndpointDecision.Allow(); }
            }
            return EndpointDecision.Probe();
        }

        // Серия подряд из 3 неудач за последнюю секунду (как «всплеск» в Lab1) — закрываем и пробуем.
        int consecutive = 0;
        for (int i = results.Count - 1; i >= 0; i--)
        {
            var r = results[i];
            if (r.IsProbe) continue;
            if ((now - r.Time).TotalSeconds > 1.0) break;
            if (r.Outcome is RequestOutcome.Timeout or RequestOutcome.Unavailable) consecutive++;
            else break;
        }
        if (consecutive >= 3)
        {
            blockedAt[e.Id] = now;
            return EndpointDecision.Probe();
        }
        return EndpointDecision.Allow();
    }

    private EndpointDecision ReviewWorker(EndpointContext context)
    {
        var e = context.Endpoint;
        var now = context.Now;
        var lastSignal = e.LastHeartbeat ?? readyAt.GetValueOrDefault(e.Id, now);
        bool stale = (now - lastSignal).TotalSeconds > WorkerHeartbeatStale;
        if (!stale) return EndpointDecision.Allow();
        // Heartbeat пропал. Проба различит «упал» (Timeout) и «жив, но heartbeat теряется» (Success/Rejected).
        if (probeAliveAt.TryGetValue(e.Id, out var alive) && (now - alive).TotalSeconds < 1.0 &&
            (!probeDeadAt.TryGetValue(e.Id, out var dead) || dead < alive))
            return EndpointDecision.Allow();
        return EndpointDecision.Probe();
    }

    private bool WorkerLooksDead(long id, TimeSpan now, TimeSpan since)
    {
        if (stopped.Contains(id)) return true;
        bool deadProbe = probeDeadAt.TryGetValue(id, out var dead) && dead > since;
        bool aliveAfter = probeAliveAt.TryGetValue(id, out var alive) && alive >= dead && alive > since;
        bool hbAfter = workerHeartbeat.TryGetValue(id, out var hb) && hb > since;
        return deadProbe && !aliveAfter && !hbAfter;
    }

    // ---------------------------------------------------------------- задания
    public JobAssignmentDecision? SelectJobAssignment(JobSchedulingContext context, Random random)
    {
        if (context.QueuedJobs.Count == 0 || context.AvailableWorkers.Count == 0) return null;
        var now = context.Now;

        // Самый быстрый свободный воркер.
        var worker = context.AvailableWorkers.OrderByDescending(w => w.Speed).ThenBy(w => w.Id).First();

        // Сначала отбрасываем задания, клиент которых гарантированно ушёл.
        foreach (var j in context.QueuedJobs)
        {
            double age = (now - j.Request.CreatedAt).TotalSeconds;
            if (age + j.Request.EstimatedWorkSeconds / 1.25 / worker.Speed > GeneratePatienceMax)
                return JobAssignmentDecision.Reject(j.Id);
        }

        // Выбираем задание с максимальной ожидаемой выручкой на секунду работы воркера.
        JobInfo? best = null;
        double bestRate = double.MinValue;
        foreach (var j in context.QueuedJobs)
        {
            double duration = j.Request.EstimatedWorkSeconds / worker.Speed + 0.25;
            double finish = (now - j.Request.CreatedAt).TotalSeconds + duration;
            double p = SurvivalProbability(finish);
            double rate = (double)j.Request.Revenue * p / duration;
            // При равенстве — более старое (FIFO), чтобы не морить очередь.
            if (rate > bestRate + 1e-9) { bestRate = rate; best = j; }
        }
        if (best == null) return null;
        return JobAssignmentDecision.Assign(best.Id, worker.Id);
    }

    // Вероятность, что клиент ещё ждёт через t секунд после прихода (терпение равномерно на [min, prior]).
    private static double SurvivalProbability(double t)
    {
        if (t <= GeneratePatienceMin) return 1.0;
        if (t >= GeneratePrior)
            return 0.15 * Math.Max(0, (GeneratePatienceMax - t) / (GeneratePatienceMax - GeneratePrior));
        return 0.15 + 0.85 * (GeneratePrior - t) / (GeneratePrior - GeneratePatienceMin);
    }

    public JobRecoveryDecision ReviewJob(JobRecoveryContext context, Random random)
    {
        var job = context.Job;
        var now = context.Now;
        if (job.WorkerId is not { } workerId || job.AssignedAt is not { } assignedAt) return JobRecoveryDecision.KeepWaiting();

        if (stopped.Contains(workerId)) return JobRecoveryDecision.RequeueAfter(TimeSpan.Zero);

        workerHeartbeat.TryGetValue(workerId, out var workerHb);
        if (job.LastHeartbeat is not { } jobHb)
        {
            // Воркер шлёт heartbeat, но про это задание молчит — назначение потерялось в сети.
            if (workerHb > assignedAt + TimeSpan.FromSeconds(0.6)) return JobRecoveryDecision.RequeueAfter(TimeSpan.Zero);
            if ((now - assignedAt).TotalSeconds > WorkerHeartbeatStale && WorkerLooksDead(workerId, now, assignedAt))
                return JobRecoveryDecision.RequeueAfter(TimeSpan.Zero);
            return JobRecoveryDecision.KeepWaiting();
        }

        if ((now - jobHb).TotalSeconds <= WorkerHeartbeatStale) return JobRecoveryDecision.KeepWaiting();
        // Воркер жив, а задание пропало (например, после краша и восстановления).
        if (workerHb > jobHb + TimeSpan.FromSeconds(0.6)) return JobRecoveryDecision.RequeueAfter(TimeSpan.Zero);
        // Воркер молчит и не отвечает на пробу — считаем, что работа потеряна.
        if (WorkerLooksDead(workerId, now, jobHb)) return JobRecoveryDecision.RequeueAfter(TimeSpan.Zero);
        // Совсем долго нет вестей, хотя оценка работы давно вышла — страховка.
        if ((now - assignedAt).TotalSeconds > job.Request.EstimatedWorkSeconds * 2.5 + 5 && (now - jobHb).TotalSeconds > 4)
            return JobRecoveryDecision.RequeueAfter(TimeSpan.Zero);
        return JobRecoveryDecision.KeepWaiting();
    }

    // ---------------------------------------------------------------- мощности
    public CapacityPlan ReviewCapacity(CapacityContext context, Random random)
    {
        var s = context.Settings;
        settings = s;
        var now = context.Now;

        // Спрос на воркеров: темп поступления работы за последние 10 с + разбор очереди.
        while (generateArrivals.Count > 0 && (now - generateArrivals.Peek().At).TotalSeconds > 10) generateArrivals.Dequeue();
        double window = Math.Min(10, Math.Max(1, now.TotalSeconds));
        double workRate = generateArrivals.Sum(a => a.Work) / window;
        double backlog = 0;
        foreach (var j in context.QueuedJobs)
        {
            double age = (now - j.Request.CreatedAt).TotalSeconds;
            if (SurvivalProbability(age + j.Request.EstimatedWorkSeconds) > 0.05) backlog += j.Request.EstimatedWorkSeconds;
        }
        var workers = context.Instances.Where(i => i.Role == InstanceRole.Worker && i.State is InstanceState.Ready or InstanceState.Starting).ToList();
        var apis = context.Instances.Where(i => i.Role == InstanceRole.Api && i.State is InstanceState.Ready or InstanceState.Starting).ToList();
        double avgSpeed = s.Worker.Speed;
        int busy = workers.Count(w => w.AssignedJobs > 0);

        int desiredWorkers = (int)Math.Ceiling((workRate + backlog / 6.0) / (avgSpeed * s.Worker.Slots));
        desiredWorkers = Math.Max(desiredWorkers, 1);
        desiredWorkers = Math.Max(desiredWorkers, busy); // не останавливаем занятых

        // API: два для отказоустойчивости; третий — если один заблокирован и ресурсы позволяют.
        int desiredApis = 2;
        int blockedApis = apis.Count(a => a.Mode != EndpointMode.AllowTraffic && a.State == InstanceState.Ready);
        if (blockedApis > 0) desiredApis = 3;
        if (context.PendingCalls > apis.Count * s.Api.Slots * 2) desiredApis = Math.Max(desiredApis, apis.Count + 1);
        desiredApis = Math.Clamp(desiredApis, 1, s.MaximumApis);

        // Лимиты: число по ролям и общий бюджет вычислительных единиц (уже уходящие тоже занимают ресурсы).
        desiredWorkers = Math.Clamp(desiredWorkers, 1, s.MaximumWorkers);
        while (desiredApis * s.Api.ComputeUnits + desiredWorkers * s.Worker.ComputeUnits > s.ComputeUnitLimit)
        {
            if (desiredApis > 2) desiredApis--;
            else if (desiredWorkers > 1) desiredWorkers--;
            else break;
        }

        // Если уменьшаем воркеров — выводим самых медленных простаивающих.
        // Гистерезис: уменьшаем, только если излишек держится несколько секунд подряд,
        // иначе экземпляры запускаются и тут же гасятся (а запуск тоже оплачивается).
        var retire = new List<long>();
        int surplus = workers.Count - desiredWorkers;
        surplusStreak = surplus > 0 ? surplusStreak + 1 : 0;
        if (surplus > 0 && surplusStreak < ScaleDownDelaySeconds)
            desiredWorkers = workers.Count;
        else if (surplus > 0)
        {
            foreach (var w in workers.Where(w => w.AssignedJobs == 0 && w.State == InstanceState.Ready)
                         .OrderBy(w => w.Speed).Take(surplus))
                retire.Add(w.Id);
            desiredWorkers = workers.Count - retire.Count;
        }
        return new CapacityPlan(desiredApis, desiredWorkers, retire);
    }

    // ---------------------------------------------------------------- наблюдения
    public void Observe(SystemObservation o)
    {
        switch (o.Kind)
        {
            case ObservationKind.SimulationStarted:
                settings = o.Settings;
                break;
            case ObservationKind.WorkerHeartbeatReceived when o.EndpointId is { } w:
                workerHeartbeat[w] = o.Now;
                break;
            case ObservationKind.ProbeCompleted when o.EndpointId is { } p:
                if (o.Outcome == RequestOutcome.Timeout) probeDeadAt[p] = o.Now; else probeAliveAt[p] = o.Now;
                break;
            case ObservationKind.InstanceStopped when o.EndpointId is { } st:
                stopped.Add(st);
                break;
            case ObservationKind.InstanceReady when o.EndpointId is { } rd:
                readyAt[rd] = o.Now;
                break;
            case ObservationKind.RpcAttemptStarted when o.RequestId is { } rq && o.EndpointId is { } ep:
                lastEndpointOfRequest[rq] = ep;
                break;
            case ObservationKind.RpcAttemptCompleted when o.EndpointId is { } ce && o.Outcome is { } oc:
                RecordEndpoint(ce, oc, o.Now);
                break;
            case ObservationKind.RequestSucceeded or ObservationKind.RequestFailed when o.RequestId is { } done:
                lastEndpointOfRequest.Remove(done);
                requests.Remove(done);
                break;
        }
    }

    private void RecordEndpoint(long endpointId, RequestOutcome outcome, TimeSpan now)
    {
        if (outcome == RequestOutcome.Success) { endpointFails.Remove(endpointId); return; }
        var cur = endpointFails.GetValueOrDefault(endpointId);
        endpointFails[endpointId] = (cur.Streak + 1, now);
    }

    // Штраф API за недавнюю серию неудач (пока ReviewEndpoint его ещё не заблокировал).
    private double EndpointPenalty(long endpointId, TimeSpan now)
    {
        if (!endpointFails.TryGetValue(endpointId, out var f)) return 0;
        return (now - f.At).TotalSeconds > 2 ? 0 : f.Streak * 0.5;
    }

    // =====================================================================================
    // RPC-политика (развитие Lab1): адаптивные тайм-ауты по типу запроса,
    // задержка повтора зависит от доли успехов последних N вызовов, серии неудач штрафуются сильнее.
    // =====================================================================================
    private sealed class AdaptiveRequestPolicy : IRequestPolicy
    {
        private const int Window = 20;
        private RequestKind? expected;
        private Dictionary<long, RequestKind> kindOfRpc = new();
        private Dictionary<RequestKind, List<double>> latencies = new();
        private Dictionary<RequestKind, Queue<bool>> recent = new();
        private Dictionary<RequestKind, int> failStreak = new();

        // Движок: SelectEndpoint/OnCacheRead -> сразу GetTimeout. Запоминаем тип для этого RPC.
        public void ExpectKind(RequestKind kind) => expected = kind;
        public void ClearExpected() => expected = null;

        public TimeSpan GetTimeout(RequestContext context, Random random)
        {
            RequestKind kind;
            if (expected is { } e) { kind = e; expected = null; }
            else kind = kindOfRpc.TryGetValue(context.RequestId, out var k) ? k : RequestKind.Metadata;
            kindOfRpc[context.RequestId] = kind;

            var (min, max, fallback) = kind switch
            {
                RequestKind.Metadata => (0.08, 0.40, 0.15),
                RequestKind.Preview => (0.15, 0.80, 0.30),
                _ => (0.10, 0.60, 0.25)
            };
            double t = fallback;
            if (latencies.TryGetValue(kind, out var list) && list.Count >= 10)
            {
                var sorted = list.OrderBy(x => x).ToArray();
                double p95 = sorted[(int)Math.Ceiling(sorted.Length * 0.95) - 1];
                t = p95 * 1.8 + 0.02;
            }
            // Повторная попытка — чуть терпеливее (вдруг это была очередь, а не потеря).
            t *= 1 + 0.25 * Math.Min(context.Attempt - 1, 3);
            return TimeSpan.FromSeconds(Math.Clamp(t, min, max));
        }

        public RetryDecision OnResult(RequestObservation observation, Random random)
        {
            var kind = kindOfRpc.TryGetValue(observation.RequestId, out var k) ? k : RequestKind.Metadata;
            bool ok = observation.Outcome == RequestOutcome.Success;
            Remember(kind, ok);
            if (ok)
            {
                if (!latencies.TryGetValue(kind, out var list)) latencies[kind] = list = new List<double>();
                list.Add(observation.Elapsed.TotalSeconds);
                if (list.Count > 200) list.RemoveAt(0);
                kindOfRpc.Remove(observation.RequestId);
                return RetryDecision.NoRetry();
            }
            if (observation.Outcome is RequestOutcome.PolicyRejected or RequestOutcome.Stale)
            {
                kindOfRpc.Remove(observation.RequestId);
                return RetryDecision.NoRetry();
            }

            int maxAttempts = kind == RequestKind.Generate ? 12 : 4;
            if (observation.Attempt >= maxAttempts)
            {
                kindOfRpc.Remove(observation.RequestId);
                return RetryDecision.NoRetry();
            }

            // Задержка: маленькая при единичной потере, растёт при низкой доле успехов и серии неудач.
            double successRate = SuccessRate(kind);
            int streak = failStreak.GetValueOrDefault(kind);
            double baseDelay = observation.Outcome == RequestOutcome.Rejected ? 0.03 : 0.005;
            double delay = baseDelay * (1 + 4 * (1 - successRate)) * Math.Pow(1.5, Math.Min(streak, 6) / 2.0);
            if (kind == RequestKind.Generate) delay = Math.Max(delay, 0.02) * Math.Pow(1.5, Math.Min(observation.Attempt - 1, 5));
            delay *= 0.8 + 0.4 * random.NextDouble(); // джиттер
            return RetryDecision.RetryAfter(TimeSpan.FromSeconds(Math.Min(delay, kind == RequestKind.Generate ? 1.0 : 0.15)));
        }

        private void Remember(RequestKind kind, bool ok)
        {
            if (!recent.TryGetValue(kind, out var q)) recent[kind] = q = new Queue<bool>();
            q.Enqueue(ok);
            if (q.Count > Window) q.Dequeue();
            failStreak[kind] = ok ? 0 : failStreak.GetValueOrDefault(kind) + 1;
        }

        private double SuccessRate(RequestKind kind) =>
            recent.TryGetValue(kind, out var q) && q.Count > 0 ? q.Count(x => x) / (double)q.Count : 1.0;
    }
}
