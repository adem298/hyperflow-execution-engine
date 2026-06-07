import { EventBus } from '../../src/utils/event-bus';
import { SystemEvent } from '../../src/utils/types';

describe('EventBus', () => {
  let bus: EventBus;

  beforeEach(() => {
    bus = new EventBus();
  });

  afterEach(() => {
    bus.removeAllListeners();
  });

  test('emits and receives events', (done) => {
    bus.on(SystemEvent.BLOCK_NEW, (payload) => {
      expect(payload.event).toBe(SystemEvent.BLOCK_NEW);
      expect(payload.data).toEqual({ blockNumber: '123' });
      expect(payload.source).toBe('test');
      expect(payload.timestamp).toBeDefined();
      done();
    });

    bus.emit(SystemEvent.BLOCK_NEW, { blockNumber: '123' }, 'test');
  });

  test('supports multiple listeners', () => {
    const results: string[] = [];

    bus.on(SystemEvent.BLOCK_NEW, () => results.push('handler1'));
    bus.on(SystemEvent.BLOCK_NEW, () => results.push('handler2'));

    bus.emit(SystemEvent.BLOCK_NEW, {}, 'test');

    expect(results).toEqual(['handler1', 'handler2']);
  });

  test('once fires only once', () => {
    let count = 0;

    bus.once(SystemEvent.BLOCK_NEW, () => count++);

    bus.emit(SystemEvent.BLOCK_NEW, {}, 'test');
    bus.emit(SystemEvent.BLOCK_NEW, {}, 'test');

    expect(count).toBe(1);
  });

  test('tracks event stats', () => {
    bus.on(SystemEvent.BLOCK_NEW, () => {});
    bus.emit(SystemEvent.BLOCK_NEW, {}, 'test');
    bus.emit(SystemEvent.BLOCK_NEW, {}, 'test');

    const stats = bus.getStats();
    expect(stats[SystemEvent.BLOCK_NEW].emitted).toBe(2);
    expect(stats[SystemEvent.BLOCK_NEW].listeners).toBe(1);
  });
});