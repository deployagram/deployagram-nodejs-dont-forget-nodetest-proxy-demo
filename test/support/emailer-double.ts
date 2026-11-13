import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';

/**
 * The Emailer's port on the host. The Proxy forwards the Emailer's calls here, so the number is
 * part of the Proxy configuration in the service test.
 */
export const EMAILER_PORT = 9050;

/** The Emailer's path. The recipient's address is in the JSON body, not the path. */
export const EMAIL_PATH = '/Emailer/email';

export interface ReceivedRequest {
  method: string;
  path: string;
  contentType: string | undefined;
  accept: string | undefined;
  body: unknown;
}

/**
 * A test double for the Emailer, as a plain HTTP server on the host. It answers POST /Emailer/email
 * with the status set by `respondWith` (204 by default), and records each request for the test to check.
 */
export class EmailerDouble {
  private server: Server | undefined;
  private status = 204;
  private readonly received: ReceivedRequest[] = [];

  async start(port = EMAILER_PORT): Promise<void> {
    // Listens on all interfaces, so the Proxy's container can reach it through the host.
    this.server = createServer((request, response) => {
      void this.handle(request, response);
    });
    await new Promise<void>((resolve, reject) => {
      this.server!.once('error', reject);
      this.server!.listen(port, '0.0.0.0', () => resolve());
    });
  }

  respondWith(status: number): void {
    this.status = status;
  }

  requests(): ReadonlyArray<ReceivedRequest> {
    return this.received;
  }

  clear(): void {
    this.received.length = 0;
  }

  async stop(): Promise<void> {
    if (!this.server) return;
    await new Promise<void>((resolve) => this.server!.close(() => resolve()));
    this.server = undefined;
  }

  private async handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    const text = await readBody(request);
    const path = new URL(request.url ?? '/', 'http://emailer').pathname;
    if (request.method === 'POST' && path === EMAIL_PATH) {
      this.received.push({
        method: request.method,
        path,
        contentType: request.headers['content-type'],
        accept: request.headers['accept'],
        body: text ? JSON.parse(text) : undefined,
      });
      response.writeHead(this.status).end();
      return;
    }
    response.writeHead(404).end();
  }
}

function readBody(request: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    request.on('data', (chunk: Buffer) => chunks.push(chunk));
    request.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    request.on('error', reject);
  });
}
