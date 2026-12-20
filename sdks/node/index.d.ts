export interface SerengetiBrokerOptions {
  host?: string;
  port?: number;
  authFile?: string;
  auth_file?: string;
  storagePath?: string;
  storage_path?: string;
  bufferSize?: number;
  buffer_size?: number;
  socketBacklog?: number;
  socket_backlog?: number;
  maxReadBufferSize?: number;
  max_read_buffer_size?: number;
  maxRetainedBufferSize?: number;
  max_retained_buffer_size?: number;
  maxPacketErrors?: number;
  max_packet_errors?: number;
  messageSendTimeout?: number;
  message_send_timeout?: number;
  workerThreads?: number;
  worker_threads?: number;
}

export class SerengetiBroker {
  constructor(options?: SerengetiBrokerOptions);
  static start(options?: SerengetiBrokerOptions): SerengetiBroker;
  readonly host: string;
  readonly port: number;
  readonly address: string;
  readonly running: boolean;
  readonly version: string;
  stop(): void;
  close(): void;
  [Symbol.dispose]?(): void;
}

export function findLibrary(): string;
export function libraryVersion(): string;
