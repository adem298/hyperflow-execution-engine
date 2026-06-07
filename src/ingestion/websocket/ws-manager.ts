import WebSocket from 'ws';
import { createLogger } from '../../utils/logger';
import { EventBus } from '../../utils/event-bus';
import { SystemEvent } from '../../utils/types';
import { LatencyTracker, CircuitBreaker } from '../../utils/timing';

const logger = createLogger('WebSocketManager');

export interface WsManagerConfig {
  endpoints: string[];
  reconnectIntervalMs: number;
  maxReconnectAttempts: number;
  pingIntervalMs: number;
  pongTimeoutMs: number;
  messageBufferSize: number;
}

interface WsConnection {
  ws: WebSocket;
  endpoint: string;
  isAlive: boolean;
  reconnectAttempts: number;
  connectedAt?: number;
  lastMessageAt?: number;
  messageCount: number;
  subscriptions: Set<string>;
}

export class WebSocketManager {
  private connections: Map<string, WsConnection> = new Map();
  private messageHandlers: Map<string, ((data: unknown) => void)[]> = new Map();
  private pingIntervals: Map<string, NodeJS.Timeout> = new Map();
  private reconnectTimeouts: Map<string, NodeJS.Timeout> = new Map();
  private latencyTracker: LatencyTracker;
  private circuitBreakers: Map<string, CircuitBreaker> = new Map();
  private isShuttingDown: boolean = false;
  private messageBuffer: Array<{ endpoint: string; data: unknown; timestamp: number }> = [];

  constructor(
    private config: WsManagerConfig,
    private eventBus: EventBus,
  ) {
    this.latencyTracker = new LatencyTracker(500);
  }

  async connect(): Promise<void> {
    logger.info('Connecting to WebSocket endpoints', {
      endpoints: this.config.endpoints,
    });

    const connectionPromises = this.config.endpoints.map((endpoint) =>
      this.connectToEndpoint(endpoint),
    );

    await Promise.allSettled(connectionPromises);

    const connected = Array.from(this.connections.values()).filter(
      (c) => c.ws.readyState === WebSocket.OPEN,
    );

    logger.info(`WebSocket connections established: ${connected.length}/${this.config.endpoints.length}`);

    if (connected.length === 0) {
      throw new Error('Failed to connect to any WebSocket endpoint');
    }
  }

  private async connectToEndpoint(endpoint: string): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      try {
        const ws = new WebSocket(endpoint, {
          handshakeTimeout: 10000,
          maxPayload: 100 * 1024 * 1024, // 100MB
        });

        const connection: WsConnection = {
          ws,
          endpoint,
          isAlive: false,
          reconnectAttempts: 0,
          messageCount: 0,
          subscriptions: new Set(),
        };

        ws.on('open', () => {
          connection.isAlive = true;
          connection.connectedAt = Date.now();
          connection.reconnectAttempts = 0;

          logger.info(`WebSocket connected: ${endpoint}`);
          this.eventBus.emit(SystemEvent.WS_CONNECTED, { endpoint }, 'WebSocketManager');

          // Setup ping/pong keepalive
          this.setupPingPong(endpoint, connection);

          // Resubscribe if this is a reconnection
          this.resubscribe(connection);

          resolve();
        });

        ws.on('message', (raw: WebSocket.RawData) => {
          const receiveTime = Date.now();
          connection.lastMessageAt = receiveTime;
          connection.messageCount++;

          try {
            const data = JSON.parse(raw.toString());
            this.handleMessage(endpoint, data, receiveTime);
          } catch (parseError) {
            logger.warn('Failed to parse WebSocket message', {
              endpoint,
              error: (parseError as Error).message,
              rawLength: raw.toString().length,
            });
          }
        });

        ws.on('pong', () => {
          connection.isAlive = true;
        });

        ws.on('error', (error) => {
          logger.error(`WebSocket error: ${endpoint}`, { error: error.message });
          this.eventBus.emit(SystemEvent.RPC_ERROR, { endpoint, error: error.message }, 'WebSocketManager');
        });

        ws.on('close', (code, reason) => {
          logger.warn(`WebSocket closed: ${endpoint}`, {
            code,
            reason: reason.toString(),
          });

          connection.isAlive = false;
          this.clearPingPong(endpoint);
          this.eventBus.emit(SystemEvent.WS_DISCONNECTED, { endpoint, code }, 'WebSocketManager');

          if (!this.isShuttingDown) {
            this.scheduleReconnect(endpoint, connection);
          }
        });

        this.connections.set(endpoint, connection);

        if (!this.circuitBreakers.has(endpoint)) {
          this.circuitBreakers.set(endpoint, new CircuitBreaker(5, 30000));
        }

        // Connection timeout
        setTimeout(() => {
          if (ws.readyState !== WebSocket.OPEN) {
            ws.terminate();
            reject(new Error(`Connection timeout: ${endpoint}`));
          }
        }, 10000);
      } catch (error) {
        reject(error);
      }
    });
  }

  private setupPingPong(endpoint: string, connection: WsConnection): void {
    const interval = setInterval(() => {
      if (!connection.isAlive) {
        logger.warn(`WebSocket ping timeout: ${endpoint}`);
        connection.ws.terminate();
        return;
      }

      connection.isAlive = false;
      connection.ws.ping();
    }, this.config.pingIntervalMs);

    this.pingIntervals.set(endpoint, interval);
  }

  private clearPingPong(endpoint: string): void {
    const interval = this.pingIntervals.get(endpoint);
    if (interval) {
      clearInterval(interval);
      this.pingIntervals.delete(endpoint);
    }
  }

  private scheduleReconnect(endpoint: string, connection: WsConnection): void {
    if (connection.reconnectAttempts >= this.config.maxReconnectAttempts) {
      logger.error(`Max reconnect attempts reached: ${endpoint}`);
      return;
    }

    const delay = Math.min(
      this.config.reconnectIntervalMs * Math.pow(2, connection.reconnectAttempts),
      30000,
    );

    connection.reconnectAttempts++;

    logger.info(`Scheduling reconnect: ${endpoint}`, {
      attempt: connection.reconnectAttempts,
      delayMs: delay,
    });

    this.eventBus.emit(
      SystemEvent.WS_RECONNECTING,
      { endpoint, attempt: connection.reconnectAttempts, delayMs: delay },
      'WebSocketManager',
    );

    const timeout = setTimeout(async () => {
      try {
        await this.connectToEndpoint(endpoint);
      } catch (error) {
        logger.error(`Reconnect failed: ${endpoint}`, {
          error: (error as Error).message,
        });
      }
    }, delay);

    this.reconnectTimeouts.set(endpoint, timeout);
  }

  private resubscribe(connection: WsConnection): void {
    for (const sub of connection.subscriptions) {
      try {
        connection.ws.send(sub);
        logger.debug(`Resubscribed: ${connection.endpoint}`, { subscription: sub });
      } catch (error) {
        logger.error(`Failed to resubscribe: ${connection.endpoint}`, {
          error: (error as Error).message,
        });
      }
    }
  }

  subscribe(channel: string, message: unknown): void {
    const payload = JSON.stringify(message);

    for (const [endpoint, connection] of this.connections) {
      if (connection.ws.readyState === WebSocket.OPEN) {
        connection.ws.send(payload);
        connection.subscriptions.add(payload);
        logger.debug(`Subscribed to ${channel} on ${endpoint}`);
      }
    }
  }

  onMessage(channel: string, handler: (data: unknown) => void): void {
    const handlers = this.messageHandlers.get(channel) || [];
    handlers.push(handler);
    this.messageHandlers.set(channel, handlers);
  }

  private handleMessage(endpoint: string, data: unknown, receiveTime: number): void {
    // Buffer for burst protection
    if (this.messageBuffer.length >= this.config.messageBufferSize) {
      this.messageBuffer.shift();
    }
    this.messageBuffer.push({ endpoint, data, timestamp: receiveTime });

    // Route to channel handlers
    const channel = this.extractChannel(data);
    const handlers = this.messageHandlers.get(channel);
    if (handlers) {
      for (const handler of handlers) {
        try {
          handler(data);
        } catch (error) {
          logger.error('Message handler error', {
            channel,
            endpoint,
            error: (error as Error).message,
          });
        }
      }
    }

    // Also emit to wildcard handlers
    const wildcardHandlers = this.messageHandlers.get('*');
    if (wildcardHandlers) {
      for (const handler of wildcardHandlers) {
        try {
          handler(data);
        } catch (error) {
          logger.error('Wildcard handler error', {
            endpoint,
            error: (error as Error).message,
          });
        }
      }
    }
  }

  private extractChannel(data: unknown): string {
    if (typeof data === 'object' && data !== null) {
      const obj = data as Record<string, unknown>;
      return (obj.channel || obj.type || obj.method || 'unknown') as string;
    }
    return 'unknown';
  }

  send(endpoint: string, message: unknown): void {
    const connection = this.connections.get(endpoint);
    if (!connection || connection.ws.readyState !== WebSocket.OPEN) {
      throw new Error(`WebSocket not connected: ${endpoint}`);
    }
    connection.ws.send(JSON.stringify(message));
  }

  sendToAll(message: unknown): void {
    const payload = JSON.stringify(message);
    for (const [endpoint, connection] of this.connections) {
      if (connection.ws.readyState === WebSocket.OPEN) {
        connection.ws.send(payload);
      }
    }
  }

  getHealthyEndpoints(): string[] {
    return Array.from(this.connections.entries())
      .filter(([_, conn]) => conn.ws.readyState === WebSocket.OPEN && conn.isAlive)
      .map(([endpoint]) => endpoint);
  }

  getStats(): Record<string, unknown> {
    const stats: Record<string, unknown> = {};
    for (const [endpoint, connection] of this.connections) {
      stats[endpoint] = {
        state: connection.ws.readyState,
        isAlive: connection.isAlive,
        connectedAt: connection.connectedAt,
        lastMessageAt: connection.lastMessageAt,
        messageCount: connection.messageCount,
        reconnectAttempts: connection.reconnectAttempts,
        subscriptions: connection.subscriptions.size,
      };
    }
    return {
      connections: stats,
      latency: this.latencyTracker.getStats(),
      bufferSize: this.messageBuffer.length,
    };
  }

  async shutdown(): Promise<void> {
    this.isShuttingDown = true;
    logger.info('Shutting down WebSocket connections');

    // Clear all timers
    for (const [endpoint] of this.connections) {
      this.clearPingPong(endpoint);
      const timeout = this.reconnectTimeouts.get(endpoint);
      if (timeout) clearTimeout(timeout);
    }

    // Close all connections
    for (const [endpoint, connection] of this.connections) {
      connection.ws.close(1000, 'Shutdown');
    }

    this.connections.clear();
    this.messageHandlers.clear();
    logger.info('WebSocket shutdown complete');
  }
}