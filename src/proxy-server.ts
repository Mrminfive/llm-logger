import * as http from 'http';
import * as https from 'https';
import * as net from 'net';
import * as zlib from 'zlib';
import * as fs from 'fs';
import * as path from 'path';
import chalk from 'chalk';
import { marked } from 'marked';
import TerminalRenderer from 'marked-terminal';

export interface ProxyServerOptions {
  localPort: number;
  remoteHost: string;
  remotePort: number;
  useHttps?: boolean;
  localHttps?: boolean;
  logBody?: boolean;
  mergeSse?: boolean;
  debug?: boolean;
  chatMode?: boolean;
  verbose?: boolean;
}

interface SseEvent {
  event?: string;
  data?: string;
  id?: string;
}

interface PendingRequest {
  timestamp: string;
  method: string;
  url: string;
  reqHeaders: http.IncomingHttpHeaders;
  reqBody?: unknown;
}

interface Session {
  id: string;
  name: string;
  requests: SessionRequest[];
  createdAt: string;
  updatedAt: string;
}

interface SessionRequest {
  requestId: string;
  timestamp: string;
  request: {
    method: string;
    url: string;
    headers: http.IncomingHttpHeaders;
    body?: unknown;
  };
  response: {
    statusCode: number;
    statusMessage: string;
    headers: http.IncomingHttpHeaders;
    body?: unknown;
  };
}

interface SseMessage {
  requestId: string;
  events: SseEvent[];
  mergedContent: string;
}

export class ProxyServer {
  private server: http.Server | https.Server;
  private options: ProxyServerOptions;
  private sseMessages: Map<string, SseMessage> = new Map();
  private pendingRequests: Map<string, PendingRequest> = new Map();
  private sessions: Map<string, Session> = new Map();
  private logDir: string = process.cwd();

  constructor(options: ProxyServerOptions) {
    this.options = options;
    
    // Configure marked with terminal renderer
    marked.setOptions({
      renderer: new TerminalRenderer({
        code: chalk.cyan,
        blockquote: chalk.gray,
        html: chalk.gray,
        heading: chalk.green.bold,
        firstHeading: chalk.green.bold.underline,
        hr: chalk.gray,
        listitem: chalk.white,
        paragraph: chalk.white,
        strong: chalk.bold,
        em: chalk.italic,
        codespan: chalk.cyan,
        del: chalk.strikethrough,
        link: chalk.blue.underline,
        href: chalk.blue.underline
      }) as any
    });
    
    if (options.localHttps) {
      this.server = https.createServer(this.handleRequest.bind(this));
    } else {
      this.server = http.createServer(this.handleRequest.bind(this));
    }

    this.server.on('connect', this.handleConnect.bind(this));
  }

  async start(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.server.listen(this.options.localPort, () => {
        resolve();
      });

      this.server.on('error', (error) => {
        reject(error);
      });
    });
  }

  private async handleRequest(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    const startTime = Date.now();
    const requestId = Math.random().toString(36).substring(2, 11);
    
    let requestBody = Buffer.alloc(0);
    
    this.logRequest(requestId, req);

    const options: http.RequestOptions | https.RequestOptions = {
      hostname: this.options.remoteHost,
      port: this.options.remotePort,
      path: req.url,
      method: req.method,
      headers: { ...req.headers }
    };

    if (options.headers && typeof options.headers === 'object' && !Array.isArray(options.headers)) {
      delete (options.headers as any).host;
      (options.headers as any).host = `${this.options.remoteHost}:${this.options.remotePort}`;
    }

    const proxyReq = this.options.useHttps 
      ? https.request(options, (proxyRes) => this.handleResponse(requestId, proxyRes, res, startTime))
      : http.request(options, (proxyRes) => this.handleResponse(requestId, proxyRes, res, startTime));

    proxyReq.on('error', (error) => {
      console.error(chalk.red(`[${requestId}] ❌ Proxy request error:`), error.message);
      if (!res.headersSent) {
        res.writeHead(500, { 'Content-Type': 'text/plain' });
        res.end('Proxy Error');
      }
    });

    req.on('data', (chunk) => {
      requestBody = Buffer.concat([requestBody, chunk]);
      proxyReq.write(chunk);
    });

    req.on('end', () => {
      // Store request data for file logging
      let reqBodyParsed: unknown;
      if (requestBody.length > 0) {
        const reqBodyStr = this.getFullBody(requestBody, req.headers['content-encoding'] as string);
        try {
          reqBodyParsed = JSON.parse(reqBodyStr);
        } catch {
          reqBodyParsed = reqBodyStr;
        }
      }
      this.pendingRequests.set(requestId, {
        timestamp: new Date().toISOString(),
        method: req.method || 'UNKNOWN',
        url: req.url || '/',
        reqHeaders: req.headers,
        reqBody: reqBodyParsed,
      });
      
      if ((this.options.logBody || this.options.chatMode) && requestBody.length > 0) {
        this.logRequestBody(requestId, requestBody, req.headers);
      }
      proxyReq.end();
    });

    req.on('error', (error) => {
      console.error(chalk.red(`[${requestId}] ❌ Client request error:`), error.message);
      proxyReq.destroy();
    });
  }

  private handleResponse(
    requestId: string, 
    proxyRes: http.IncomingMessage, 
    res: http.ServerResponse, 
    startTime: number
  ): void {
    const duration = Date.now() - startTime;
    let responseBody = Buffer.alloc(0);
    
    this.logResponse(requestId, proxyRes, duration);

    res.writeHead(proxyRes.statusCode || 200, proxyRes.headers);

    proxyRes.on('data', (chunk) => {
      responseBody = Buffer.concat([responseBody, chunk]);
      res.write(chunk);
    });

    proxyRes.on('end', () => {
      if ((this.options.logBody || this.options.chatMode) && responseBody.length > 0) {
        this.logResponseBody(requestId, responseBody, proxyRes.headers);
      }

      // Save request+response to JSON file
      let resBodyParsed: unknown;
      if (responseBody.length > 0) {
        const resBodyStr = this.getFullBody(responseBody, proxyRes.headers['content-encoding'] as string);
        const contentType = proxyRes.headers['content-type'] as string ?? '';
        if (contentType.includes('text/event-stream')) {
          // Merge all SSE events into a complete Anthropic message object
          const events = this.parseSseEvents(resBodyStr);
          resBodyParsed = this.mergeSseIntoMessage(events);
        } else {
          try {
            resBodyParsed = JSON.parse(resBodyStr);
          } catch {
            resBodyParsed = resBodyStr;
          }
        }
      }
      this.saveRequestLog(requestId, {
        statusCode: proxyRes.statusCode || 0,
        statusMessage: proxyRes.statusMessage || '',
        resHeaders: proxyRes.headers,
        resBody: resBodyParsed,
      });

      res.end();
    });

    proxyRes.on('error', (error) => {
      console.error(chalk.red(`[${requestId}] ❌ Proxy response error:`), error.message);
      if (!res.writableEnded) {
        res.end();
      }
    });
  }

  private handleConnect(req: http.IncomingMessage, clientSocket: net.Socket, head: Buffer): void {
    const requestId = Math.random().toString(36).substring(2, 11);
    const startTime = Date.now();
    
    console.log(chalk.magenta(`[${requestId}] 🔒 CONNECT ${req.url}`));

    const { hostname, port } = this.parseConnectUrl(req.url || '');
    
    const serverSocket = net.createConnection({
      host: hostname,
      port: parseInt(port)
    }, () => {
      clientSocket.write('HTTP/1.1 200 Connection Established\r\n\r\n');
      serverSocket.write(head);
      serverSocket.pipe(clientSocket);
      clientSocket.pipe(serverSocket);
      
      const duration = Date.now() - startTime;
      console.log(chalk.green(`[${requestId}] ✅ CONNECT established (${duration}ms)`));
    });

    serverSocket.on('error', (error) => {
      console.error(chalk.red(`[${requestId}] ❌ CONNECT error:`), error.message);
      clientSocket.end();
    });

    clientSocket.on('error', (error) => {
      console.error(chalk.red(`[${requestId}] ❌ Client socket error:`), error.message);
      serverSocket.end();
    });
  }

  private parseConnectUrl(connectUrl: string): { hostname: string; port: string } {
    const parts = connectUrl.split(':');
    return {
      hostname: parts[0],
      port: parts[1] || '443'
    };
  }

  private logRequest(requestId: string, req: http.IncomingMessage): void {
    if (this.options.chatMode && !this.options.logBody) {
      return; // Skip regular request logging in chat mode unless log-body is also enabled
    }
    
    const timestamp = new Date().toISOString();
    const method = req.method?.toUpperCase() || 'UNKNOWN';
    const url = req.url || '/';
    const userAgent = req.headers['user-agent'] || 'Unknown';
    
    console.log(chalk.cyan(`[${requestId}] 📤 ${timestamp}`));
    console.log(chalk.blue(`[${requestId}] ${method} ${url}`));
    console.log(chalk.gray(`[${requestId}] User-Agent: ${userAgent}`));
    
    if (req.headers['content-length']) {
      console.log(chalk.gray(`[${requestId}] Content-Length: ${req.headers['content-length']}`));
    }
    
    if (req.headers['content-type']) {
      console.log(chalk.gray(`[${requestId}] Content-Type: ${req.headers['content-type']}`));
    }
  }

  private logResponse(requestId: string, proxyRes: http.IncomingMessage, duration: number): void {
    if (this.options.chatMode && !this.options.logBody) {
      return; // Skip regular response logging in chat mode unless log-body is also enabled
    }
    
    const statusCode = proxyRes.statusCode || 0;
    const statusColor = statusCode >= 400 ? chalk.red : statusCode >= 300 ? chalk.yellow : chalk.green;
    
    console.log(chalk.cyan(`[${requestId}] 📥 Response`));
    console.log(statusColor(`[${requestId}] ${statusCode} ${proxyRes.statusMessage || ''} (${duration}ms)`));
    
    if (proxyRes.headers['content-length']) {
      console.log(chalk.gray(`[${requestId}] Content-Length: ${proxyRes.headers['content-length']}`));
    }
    
    if (proxyRes.headers['content-type']) {
      console.log(chalk.gray(`[${requestId}] Content-Type: ${proxyRes.headers['content-type']}`));
    }
    
    console.log(chalk.gray('─'.repeat(60)));
  }

  private logRequestBody(requestId: string, body: Buffer, headers?: http.IncomingHttpHeaders): void {
    const contentEncoding = headers?.['content-encoding'] as string;
    
    if (this.options.chatMode) {
      // For chat mode, we need the full body to extract messages
      const fullBodyStr = this.getFullBody(body, contentEncoding);
      this.extractChatMessage(requestId, fullBodyStr, 'user');
    }
  }

  private logResponseBody(requestId: string, body: Buffer, headers?: http.IncomingHttpHeaders): void {
    const contentType = headers?.['content-type'] as string;
    const contentEncoding = headers?.['content-encoding'] as string;
    
    // Handle Server-Sent Events specially
    if ((this.options.mergeSse || this.options.chatMode) && contentType?.includes('text/event-stream')) {
      this.processSseStream(requestId, body);
      return;
    }
    
    if (this.options.chatMode) {
      // For chat mode, we need the full body to extract messages
      const fullBodyStr = this.getFullBody(body, contentEncoding);
      this.extractChatMessage(requestId, fullBodyStr, 'assistant');
    }
    
    // For display, use formatted (truncated) version
    const bodyStr = this.formatBody(body, contentEncoding);
    
    if (this.options.logBody || this.options.chatMode) {
      if (this.options.chatMode) {
        // Parse and format response in compact way
        this.formatCompactResponse(requestId, bodyStr);
      } else {
        console.log(chalk.cyan(`[${requestId}] 📥 Response Body:`));
        console.log(chalk.gray(bodyStr));
        console.log(chalk.gray('─'.repeat(60)));
      }
    }
  }

  private saveRequestLog(requestId: string, response: {
    statusCode: number;
    statusMessage: string;
    resHeaders: http.IncomingHttpHeaders;
    resBody?: unknown;
  }): void {
    const pending = this.pendingRequests.get(requestId);
    this.pendingRequests.delete(requestId);

    const timestamp = pending?.timestamp ?? new Date().toISOString();

    // Extract session ID from response headers (Anthropic API)
    let sessionId = response.resHeaders['x-session-id'] as string;

    // If no session ID, try to get it from request body or generate one
    if (!sessionId) {
      sessionId = this.extractSessionId(pending?.reqBody);
    }

    // Get or create session
    let session = this.sessions.get(sessionId);
    if (!session) {
      const sessionName = this.extractSessionName(pending?.reqBody);
      session = {
        id: sessionId,
        name: sessionName,
        requests: [],
        createdAt: timestamp,
        updatedAt: timestamp,
      };
      this.sessions.set(sessionId, session);
    }

    // Add request to session
    const sessionRequest: SessionRequest = {
      requestId,
      timestamp,
      request: {
        method: pending?.method ?? 'UNKNOWN',
        url: pending?.url ?? '/',
        headers: pending?.reqHeaders ?? {},
        body: pending?.reqBody,
      },
      response: {
        statusCode: response.statusCode,
        statusMessage: response.statusMessage,
        headers: response.resHeaders,
        body: response.resBody,
      },
    };
    session.requests.push(sessionRequest);
    session.updatedAt = timestamp;

    // Save session to file
    this.saveSession(session);
  }

  private extractSessionId(reqBody?: unknown): string {
    if (!reqBody || typeof reqBody !== 'object') {
      return this.generateSessionId();
    }

    const body = reqBody as Record<string, unknown>;

    // Try to get from custom field
    if (body.session_id) {
      return body.session_id as string;
    }

    // Generate based on first user message
    return this.generateSessionId();
  }

  private generateSessionId(): string {
    return `session-${Date.now()}-${Math.random().toString(36).substring(2, 8)}`;
  }

  private extractSessionName(reqBody?: unknown): string {
    if (!reqBody || typeof reqBody !== 'object') {
      return 'Unknown Session';
    }

    const body = reqBody as Record<string, unknown>;
    const messages = body.messages;

    if (!Array.isArray(messages) || messages.length === 0) {
      return 'Unknown Session';
    }

    // Find first user message
    for (const msg of messages) {
      if (typeof msg === 'object' && msg !== null) {
        const message = msg as Record<string, unknown>;
        if (message.role === 'user') {
          // Extract text content
          let content = '';
          if (typeof message.content === 'string') {
            content = message.content;
          } else if (Array.isArray(message.content)) {
            for (const item of message.content) {
              if (typeof item === 'object' && item !== null) {
                const contentItem = item as Record<string, unknown>;
                if (contentItem.type === 'text' && contentItem.text) {
                  content = contentItem.text as string;
                  break;
                }
              }
            }
          }

          // Clean and truncate for filename
          if (content) {
            // Remove extra whitespace and newlines
            const cleaned = content.replace(/\s+/g, ' ').trim();
            // Truncate to 50 characters
            const truncated = cleaned.length > 50 ? cleaned.substring(0, 50) + '...' : cleaned;
            // Remove characters that are invalid in filenames
            const safe = truncated.replace(/[<>:"/\\|?*]/g, '_');
            return safe || 'Unknown Session';
          }
        }
      }
    }

    return 'Unknown Session';
  }

  private saveSession(session: Session): void {
    try {
      const logsDir = path.join(this.logDir, 'logs');
      if (!fs.existsSync(logsDir)) {
        fs.mkdirSync(logsDir, { recursive: true });
      }

      // Sanitize session name for filename
      const safeName = session.name.replace(/[<>:"/\\|?*]/g, '_').substring(0, 50);
      const date = session.createdAt.replace('T', '-').slice(0, 10);
      const filename = `${date}-${safeName}.json`;
      const filepath = path.join(logsDir, filename);

      fs.writeFileSync(filepath, JSON.stringify(session, null, 2), 'utf8');
    } catch (err) {
      console.error(chalk.red(`[${session.id}] ❌ Failed to save session log:`), (err as Error).message);
    }
  }

  private getFullBody(body: Buffer, contentEncoding?: string): string {
    try {
      // Handle compressed content
      let decompressedBody = body;
      if (contentEncoding) {
        try {
          switch (contentEncoding.toLowerCase()) {
            case 'gzip':
              decompressedBody = zlib.gunzipSync(body);
              break;
            case 'deflate':
              decompressedBody = zlib.inflateSync(body);
              break;
            case 'br':
              decompressedBody = zlib.brotliDecompressSync(body);
              break;
          }
        } catch {
          return '';
        }
      }

      // Check if it's likely binary data
      if (this.isBinaryData(decompressedBody)) {
        return '';
      }

      return decompressedBody.toString('utf8');
    } catch {
      return '';
    }
  }

  private formatBody(body: Buffer, contentEncoding?: string): string {
    const maxLength = 1000;
    let bodyStr: string;

    try {
      // Handle compressed content
      let decompressedBody = body;
      if (contentEncoding) {
        try {
          switch (contentEncoding.toLowerCase()) {
            case 'gzip':
              decompressedBody = zlib.gunzipSync(body);
              break;
            case 'deflate':
              decompressedBody = zlib.inflateSync(body);
              break;
            case 'br':
              decompressedBody = zlib.brotliDecompressSync(body);
              break;
          }
        } catch {
          return `<Compressed data (${contentEncoding}): ${body.length} bytes - decompression failed>`;
        }
      }

      // Check if it's likely binary data
      if (this.isBinaryData(decompressedBody)) {
        return `<Binary data: ${body.length} bytes${contentEncoding ? ` (${contentEncoding})` : ''}>`;
      }

      bodyStr = decompressedBody.toString('utf8');
      
      if (this.isJsonContent(bodyStr)) {
        try {
          const parsed = JSON.parse(bodyStr);
          bodyStr = JSON.stringify(parsed, null, 2);
        } catch {
          // Keep original if JSON parsing fails
        }
      }
    } catch {
      return `<Binary data: ${body.length} bytes${contentEncoding ? ` (${contentEncoding})` : ''}>`;
    }

    if (bodyStr.length > maxLength) {
      bodyStr = bodyStr.substring(0, maxLength) + '\n... (truncated)';
    }

    return bodyStr;
  }

  private isBinaryData(buffer: Buffer): boolean {
    // Check for null bytes in first 512 bytes
    const sample = buffer.subarray(0, Math.min(512, buffer.length));
    for (let i = 0; i < sample.length; i++) {
      if (sample[i] === 0) {
        return true;
      }
    }
    return false;
  }

  private isJsonContent(str: string): boolean {
    const trimmed = str.trim();
    return (trimmed.startsWith('{') && trimmed.endsWith('}')) || 
           (trimmed.startsWith('[') && trimmed.endsWith(']'));
  }

  private containsMarkdown(text: string): boolean {
    // Check for common markdown patterns
    const markdownPatterns = [
      /^#{1,6}\s/m,           // Headers
      /\*\*[^*]+\*\*/,        // Bold
      /\*[^*]+\*/,            // Italic  
      /\[([^\]]+)\]\([^)]+\)/, // Links
      /^```[\s\S]*?```$/m,    // Code blocks
      /`[^`]+`/,              // Inline code
      /^[-*+]\s/m,            // Lists
      /^\d+\.\s/m,            // Numbered lists
      /^>\s/m,                // Blockquotes
      /!\[([^\]]*)\]\([^)]+\)/ // Images
    ];
    
    return markdownPatterns.some(pattern => pattern.test(text));
  }

  private renderMarkdown(text: string): string {
    try {
      // If it contains markdown, render it
      if (this.containsMarkdown(text)) {
        // Use parse instead of parseInline to support all markdown features
        const rendered = marked.parse(text) as string;
        return rendered;
      }
    } catch {
      // If rendering fails, return original text
    }
    return text;
  }

  private processSseStream(requestId: string, body: Buffer): void {
    const bodyStr = body.toString('utf8');
    const events = this.parseSseEvents(bodyStr);
    
    // Get or create SSE message tracker
    let sseMessage = this.sseMessages.get(requestId);
    if (!sseMessage) {
      sseMessage = {
        requestId,
        events: [],
        mergedContent: ''
      };
      this.sseMessages.set(requestId, sseMessage);
      
      if (!this.options.chatMode) {
        console.log(chalk.cyan(`[${requestId}] 📥 SSE Stream Started:`));
      } else {
        // In chat mode, show the assistant prefix when starting a new stream
        process.stdout.write(chalk.blue('🤖 '));
      }
    }
    
    // Add new events
    sseMessage.events.push(...events);
    
    // Extract and merge text content
    const textDeltas = events
      .filter(event => event.event === 'content_block_delta')
      .map(event => {
        try {
          const data = JSON.parse(event.data || '{}');
          return data.delta?.text || '';
        } catch {
          return '';
        }
      })
      .filter(text => text.length > 0);
    
    if (textDeltas.length > 0) {
      const newText = textDeltas.join('');
      sseMessage.mergedContent += newText;
      
      if (this.options.chatMode) {
        // In chat mode, collect text but don't display during streaming
        // We'll render everything with markdown at the end
      } else {
        console.log(chalk.gray(`[${requestId}] 📝 +${newText}`));
      }
    }
    
    // Check if stream is complete
    const hasMessageStop = events.some(event => event.event === 'message_stop');
    const hasContentBlockStop = events.some(event => event.event === 'content_block_stop');
    const hasMessageDelta = events.some(event => event.event === 'message_delta' && event.data?.includes('stop_reason'));
    
    if (hasMessageStop || hasContentBlockStop || hasMessageDelta) {
      if (this.options.chatMode) {
        // In chat mode, render the complete message with markdown
        if (sseMessage.mergedContent) {
          const rendered = this.renderMarkdown(sseMessage.mergedContent);
          console.log(chalk.blue('🤖 ') + rendered.trim());
        }
      } else {
        console.log(chalk.cyan(`[${requestId}] 📥 SSE Complete Message:`));
        const rendered = this.renderMarkdown(sseMessage.mergedContent || '<empty message>');
        console.log(chalk.green(rendered));
        console.log(chalk.gray('─'.repeat(60)));
      }
      this.sseMessages.delete(requestId);
    }
  }

  private mergeSseIntoMessage(events: SseEvent[]): unknown {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    let message: Record<string, any> | null = null;
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const contentBlocks: Record<number, Record<string, any>> = {};

    for (const event of events) {
      if (!event.event || !event.data) continue;
      let data: Record<string, any>;
      try {
        data = JSON.parse(event.data);
      } catch {
        continue;
      }

      switch (event.event) {
        case 'message_start':
          message = { ...data.message, content: [] };
          break;

        case 'content_block_start': {
          const idx: number = data.index;
          contentBlocks[idx] = { ...data.content_block };
          break;
        }

        case 'content_block_delta': {
          const idx: number = data.index;
          const block = contentBlocks[idx];
          if (!block) break;
          const delta = data.delta ?? {};
          if (delta.type === 'text_delta') {
            block.text = (block.text ?? '') + (delta.text ?? '');
          } else if (delta.type === 'thinking_delta') {
            block.thinking = (block.thinking ?? '') + (delta.thinking ?? '');
          } else if (delta.type === 'signature_delta') {
            block.signature = delta.signature ?? '';
          }
          break;
        }

        case 'content_block_stop': {
          const idx: number = data.index;
          if (message && contentBlocks[idx]) {
            message.content.push(contentBlocks[idx]);
          }
          break;
        }

        case 'message_delta':
          if (message) {
            Object.assign(message, data.delta ?? {});
            if (data.usage) {
              message.usage = { ...(message.usage ?? {}), ...data.usage };
            }
          }
          break;

        default:
          break;
      }
    }

    return message ?? { events: events.map(e => ({ event: e.event, data: e.data })) };
  }

  private parseSseEvents(sseData: string): SseEvent[] {
    const events: SseEvent[] = [];
    const lines = sseData.split('\n');
    let currentEvent: SseEvent = {};
    
    // Debug logging handled in processSseStream
    
    for (const line of lines) {
      const trimmedLine = line.trim();
      
      if (trimmedLine === '') {
        // Empty line indicates end of event
        if (Object.keys(currentEvent).length > 0) {
          events.push(currentEvent);
          // Debug logging handled in processSseStream
          currentEvent = {};
        }
      } else if (trimmedLine.startsWith('event:')) {
        currentEvent.event = trimmedLine.substring(6).trim();
      } else if (trimmedLine.startsWith('data:')) {
        const data = trimmedLine.substring(5).trim();
        currentEvent.data = (currentEvent.data || '') + data;
      } else if (trimmedLine.startsWith('id:')) {
        currentEvent.id = trimmedLine.substring(3).trim();
      }
    }
    
    // Add last event if exists
    if (Object.keys(currentEvent).length > 0) {
      events.push(currentEvent);
      // Debug logging handled in processSseStream
    }
    
    return events;
  }

  private formatCompactRequest(_requestId: string, bodyStr: string): void {
    console.log(chalk.cyan(`  📤 Request Body:`));
    try {
      const parsed = JSON.parse(bodyStr);
      console.log(chalk.gray(JSON.stringify(parsed, null, 2)));
    } catch {
      console.log(chalk.gray(bodyStr));
    }
  }
  
  private formatCompactResponse(_requestId: string, _bodyStr: string): void {
    // In chat mode, we only care about the prompts/content, not metadata
    // Response content is already handled by extractChatMessage
  }
  
  private extractChatMessage(_requestId: string, bodyStr: string, role: 'user' | 'assistant'): void {
    try {
      const data = JSON.parse(bodyStr);
      
      if (role === 'user' && data.messages && Array.isArray(data.messages)) {
        // Extract ALL messages to see the full conversation
        data.messages.forEach((message: any, idx: number) => {
          
          if (message.role === 'user') {
            console.log('');
            
            // Handle different content formats
            if (typeof message.content === 'string') {
              const rendered = this.renderMarkdown(message.content);
              console.log(chalk.green('👤 ') + rendered);
            } else if (Array.isArray(message.content)) {
              // Complex content array
              message.content.forEach((item: any) => {
                if (item.type === 'text' && item.text) {
                  // Parse and display content smartly
                  if (item.text.includes('<system-reminder>')) {
                    // Extract and show system reminders
                    const reminders = item.text.match(/<system-reminder>([\s\S]*?)<\/system-reminder>/g);
                    if (reminders) {
                      reminders.forEach((reminder: string) => {
                        const content = reminder.replace(/<\/?system-reminder>/g, '').trim();
                        console.log(chalk.yellow('  📋 System Reminder:'));
                        if (this.options.verbose) {
                          console.log(chalk.gray('  ' + content));
                        } else {
                          console.log(chalk.gray('  ' + content.substring(0, 200) + (content.length > 200 ? '...' : '')));
                        }
                      });
                    }
                    
                    // Extract the actual user message
                    const userPart = item.text.split('</system-reminder>').pop()?.trim();
                    if (userPart && userPart.length > 0) {
                      const rendered = this.renderMarkdown(userPart);
                      console.log(chalk.green('👤 ') + rendered);
                    }
                  } else if (item.text.includes('Contents of') && item.text.includes('```')) {
                    // File content
                    const fileMatch = item.text.match(/Contents of ([^:]+):/);
                    if (fileMatch) {
                      console.log(chalk.cyan(`  📄 File: ${fileMatch[1]}`));
                      if (this.options.verbose) {
                        console.log(chalk.gray('  ' + item.text));
                      } else {
                        console.log(chalk.gray(`  [${item.text.length} chars of file content]`));
                      }
                    }
                  } else {
                    // Regular message
                    const rendered = this.renderMarkdown(item.text);
                    console.log(chalk.green('👤 ') + rendered);
                  }
                } else if (item.type === 'tool_result' && item.content) {
                  // Tool results (like file reads)
                  console.log(chalk.cyan('  🔧 Tool Result:'));
                  // Check if it looks like file content with line numbers
                  if (item.content.match(/^\s*\d+→/m)) {
                    const lines = item.content.split('\n');
                    console.log(chalk.gray(`  [${lines.length} lines of file content]`));
                    if (this.options.verbose) {
                      // Show all lines
                      console.log(chalk.gray('  ' + lines.join('\n  ')));
                    } else {
                      // Show first few lines
                      console.log(chalk.gray('  ' + lines.slice(0, 5).join('\n  ')));
                      if (lines.length > 5) {
                        console.log(chalk.gray('  ...'));
                      }
                    }
                  } else {
                    if (this.options.verbose) {
                      console.log(chalk.gray('  ' + item.content));
                    } else {
                      console.log(chalk.gray('  ' + item.content.substring(0, 200) + (item.content.length > 200 ? '...' : '')));
                    }
                  }
                }
              });
            }
          } else if (message.role === 'assistant' && idx < data.messages.length - 1) {
            // Show previous assistant messages in the conversation
            const content = typeof message.content === 'string' 
              ? message.content 
              : message.content?.[0]?.text || '';
            if (content) {
              const rendered = this.renderMarkdown(content);
              if (this.options.verbose) {
                console.log(chalk.blue('🤖 ') + chalk.gray('[previous] ') + rendered);
              } else {
                const truncated = content.substring(0, 100) + '...';
                const renderedTruncated = this.renderMarkdown(truncated);
                console.log(chalk.blue('🤖 ') + chalk.gray('[previous] ') + renderedTruncated);
              }
            }
          }
        });
      } else if (role === 'assistant' && data.content && Array.isArray(data.content)) {
        // Extract assistant message from non-streaming response
        const textContent = data.content
          .filter((item: any) => item.type === 'text')
          .map((item: any) => item.text)
          .join('');
        
        if (textContent.trim()) {
          const rendered = this.renderMarkdown(textContent);
          console.log(chalk.blue('🤖 ') + rendered);
        }
      } else {
        // No matching pattern
      }
    } catch {
      // JSON parse error, skip
    }
  }
}