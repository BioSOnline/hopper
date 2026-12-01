/** Throw from a handler to send the job straight to the dead-letter state, skipping remaining retries. */
export class PermanentError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'PermanentError';
  }
}

export class JobTimeoutError extends Error {
  constructor(ms: number) {
    super(`job timed out after ${ms}ms`);
    this.name = 'JobTimeoutError';
  }
}

export class LeaseLostError extends Error {
  constructor() {
    super('lease lost: job was reclaimed by another worker');
    this.name = 'LeaseLostError';
  }
}

export class ValidationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'ValidationError';
  }
}
