import { LatencyTracker, CircuitBreaker, RateCounter } from '../../src/utils/timing';

describe('LatencyTracker', () => {
  let tracker: LatencyTracker;

  beforeEach(() => {
    tracker = new LatencyTracker(100);
  });

  test('records and calculates stats correctly', () => {
    for (let i = 1; i <= 100; i++) {
      tracker.record(i);
    }

    const stats = tracker.getStats();
    expect(stats.count).toBe(100);
    expect(stats.min).toBe(1);
    expect(stats.max).toBe(100);
    expect(stats.mean).toBe(50.5);
    expect(stats.median).toBe(51);
    expect(stats.p95).toBe(96);
    expect(stats.p99).toBe(100);
  });

  test('handles empty tracker', () => {
    const stats = tracker.getStats();
    expect(stats.count).toBe(0);
    expect(stats.min).toBe(0);
  });

  test('respects max samples limit', () => {
    for (let i = 0; i < 200; i++) {
      tracker.record(i);
    }
    const stats = tracker.getStats();
    expect(stats.count).toBe(100);
  });

  test('measure wraps async functions', async () => {
    const { result, latencyMs } = await tracker.measure(async () => {
      await new Promise((r) => setTimeout(r, 10));
      return 42;
    });

    expect(result).toBe(42);
    expect(latencyMs).toBeGreaterThan(5);
    expect(tracker.getStats().count).toBe(1);
  });
});

describe('CircuitBreaker', () => {
  test('opens after threshold failures', async () => {
    const breaker = new CircuitBreaker(3, 1000);

    for (let i = 0; i < 3; i++) {
      try {
        await breaker.execute(async () => {
          throw new Error('fail');
        });
      } catch {}
    }

    expect(breaker.getState()).toBe('open');

    await expect(
      breaker.execute(async () => 'success'),
    ).rejects.toThrow('Circuit breaker is open');
  });

  test('resets on success', async () => {
    const breaker = new CircuitBreaker(3, 1000);

    // Accumulate some failures
    for (let i = 0; i < 2; i++) {
      try {
        await breaker.execute(async () => {
          throw new Error('fail');
        });
      } catch {}
    }

    // Success resets
    await breaker.execute(async () => 'ok');
    expect(breaker.getState()).toBe('closed');
    expect(breaker.getFailures()).toBe(0);
  });

  test('transitions to half-open after timeout', async () => {
    const breaker = new CircuitBreaker(1, 50); // 50ms timeout

    try {
      await breaker.execute(async () => {
        throw new Error('fail');
      });
    } catch {}

    expect(breaker.getState()).toBe('open');

    // Wait for timeout
    await new Promise((r) => setTimeout(r, 100));

    // Should allow one attempt (half-open)
    const result = await breaker.execute(async () => 'recovered');
    expect(result).toBe('recovered');
    expect(breaker.getState()).toBe('closed');
  });
});

describe('RateCounter', () => {
  test('counts events in window', () => {
    const counter = new RateCounter(1000);

    for (let i = 0; i < 10; i++) {
      counter.increment();
    }

    expect(counter.getRate()).toBe(10);
  });

  test('calculates rate per second', () => {
    const counter = new RateCounter(1000);

    for (let i = 0; i < 50; i++) {
      counter.increment();
    }

    expect(counter.getRatePerSecond()).toBe(50);
  });
});