import EventEmitter from 'eventemitter3';
import { SystemEvent, SystemEventPayload } from './types';
import { createLogger } from './logger';

const logger = createLogger('EventBus');

export class EventBus {
  private emitter: EventEmitter;
  private eventCounts: Map<string, number> = new Map();
  private listeners: Map<string, number> = new Map();

  constructor() {
    this.emitter = new EventEmitter();
  }

  emit(event: SystemEvent, data: unknown, source: string): void {
    const payload: SystemEventPayload = {
      event,
      timestamp: Date.now(),
      data,
      source,
    };

    const count = (this.eventCounts.get(event) || 0) + 1;
    this.eventCounts.set(event, count);

    this.emitter.emit(event, payload);
  }

  on(event: SystemEvent, handler: (payload: SystemEventPayload) => void): void {
    this.emitter.on(event, handler);
    const count = (this.listeners.get(event) || 0) + 1;
    this.listeners.set(event, count);
    logger.debug(`Listener registered for ${event} (total: ${count})`);
  }

  once(event: SystemEvent, handler: (payload: SystemEventPayload) => void): void {
    this.emitter.once(event, handler);
  }

  off(event: SystemEvent, handler: (payload: SystemEventPayload) => void): void {
    this.emitter.off(event, handler);
  }

  removeAllListeners(event?: SystemEvent): void {
    if (event) {
      this.emitter.removeAllListeners(event);
      this.listeners.delete(event);
    } else {
      this.emitter.removeAllListeners();
      this.listeners.clear();
    }
  }

  getStats(): Record<string, { emitted: number; listeners: number }> {
    const stats: Record<string, { emitted: number; listeners: number }> = {};
    for (const event of Object.values(SystemEvent)) {
      stats[event] = {
        emitted: this.eventCounts.get(event) || 0,
        listeners: this.listeners.get(event) || 0,
      };
    }
    return stats;
  }
}

// Singleton for app-wide event bus
export const globalEventBus = new EventBus();