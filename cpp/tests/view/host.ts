// The host of the test, which runs in the browser: the page in a sandboxed frame, and the host's end of MCP Apps as the
// official SDK implements it. What the page sends is checked against the SDK's own schemas, and not against this
// repository's reading of the specification. table_view.browser.ts bundles this file and drives it.
import { AppBridge, PostMessageTransport } from '@modelcontextprotocol/ext-apps/app-bridge';

type Context = NonNullable<ConstructorParameters<typeof AppBridge>[3]>['hostContext'];
type Result = Parameters<AppBridge['sendToolResult']>[0];

/** What a test reads back. Everything in it can be cloned, so that it crosses from the browser to the test. */
export interface Seen {
  initialized: boolean;
  app: unknown;
  capabilities: unknown;
  sizes: { width?: number; height?: number }[];
  /** Messages of the page that the SDK did not accept, and requests that no host of MCP Apps knows. */
  faults: string[];
  frameHeight: number;
}

class Host {
  readonly frame = document.createElement('iframe');
  private passes = false;
  private bridge!: AppBridge;
  private ready!: Promise<void>;
  private readonly seen: Seen = { initialized: false, app: undefined, capabilities: undefined, sizes: [], faults: [], frameHeight: 0 };

  /** From now on this host passes the page's calls of the server's tools on, and says so to the page. */
  allowTools() {
    this.passes = true;
  }

  /** Shows `html` in a sandboxed frame of its own, and returns once the page has said that it is ready. */
  async open(html: string, context: Context = {}, sandbox = 'allow-scripts'): Promise<void> {
    this.frame.setAttribute('sandbox', sandbox);
    this.frame.style.cssText = 'display:block;width:640px;height:40px;border:0';
    document.body.append(this.frame);
    await this.connect(context);
    this.frame.srcdoc = html;
    await this.ready;
  }

  /**
   * Shows `html` the way the reference host of MCP Apps does (examples/basic-host of its repository): the frame holds a
   * document of another origin, `proxy`, which writes the page into a frame of its own and passes the messages on.
   */
  async openBehind(proxy: string, html: string, context: Context = {}): Promise<void> {
    this.frame.setAttribute('sandbox', 'allow-scripts allow-same-origin allow-forms');
    this.frame.style.cssText = 'display:block;width:640px;height:40px;border:0';
    const loaded = new Promise<void>((resolve) => {
      const listen = (event: MessageEvent) => {
        if (event.source !== this.frame.contentWindow || event.data?.method !== 'ui/notifications/sandbox-proxy-ready') return;
        window.removeEventListener('message', listen);
        resolve();
      };
      window.addEventListener('message', listen);
    });
    this.frame.src = proxy;
    document.body.append(this.frame);
    await loaded;
    await this.connect(context);
    await this.bridge.sendSandboxResourceReady({ html });
    await this.ready;
  }

  /** The host's end of MCP Apps on the frame. `ready` is done when the page has said that it is. */
  private async connect(context: Context): Promise<void> {
    const view = this.frame.contentWindow!;
    this.bridge = new AppBridge(null, { name: 'test-host', version: '1' }, this.passes ? { logging: {}, serverTools: {} } : { logging: {} }, { hostContext: context });
    if (this.passes) this.bridge.oncalltool = async (params) => (await window.callServer(params.name, params.arguments ?? {})) as never;
    this.bridge.onerror = (error) => this.seen.faults.push(String(error));
    this.bridge.fallbackRequestHandler = async (request) => {
      this.seen.faults.push(`request ${request.method}`);
      throw new Error(`no host has ${request.method}`);
    };
    this.bridge.fallbackNotificationHandler = async (notification) => {
      this.seen.faults.push(`notification ${notification.method}`);
    };
    this.bridge.onsizechange = (size) => {
      this.seen.sizes.push(size);
      if (size.height !== undefined) this.frame.style.height = `${size.height}px`; // as much room as it takes
    };
    this.ready = new Promise<void>((resolve) => {
      this.bridge.oninitialized = () => {
        this.seen.initialized = true;
        resolve();
      };
    });
    const transport = new PostMessageTransport(view, view);
    transport.onerror = (error) => this.seen.faults.push(String(error));
    await this.bridge.connect(transport);
  }

  state(): Seen {
    return { ...this.seen, app: this.bridge.getAppVersion(), capabilities: this.bridge.getAppCapabilities(), frameHeight: this.frame.getBoundingClientRect().height };
  }

  input(args: Record<string, unknown>) {
    return this.bridge.sendToolInput({ arguments: args });
  }

  result(result: Result) {
    return this.bridge.sendToolResult(result);
  }

  cancelled(reason?: string) {
    return this.bridge.sendToolCancelled(reason === undefined ? {} : { reason });
  }

  context(changed: NonNullable<Context>) {
    return this.bridge.sendHostContextChange(changed);
  }

  teardown() {
    return this.bridge.teardownResource({});
  }

  /** Sends the page one message as it is, whatever it is, and returns its answer if the message is a request. */
  raw(message: unknown): Promise<unknown> {
    const view = this.frame.contentWindow!;
    const id = typeof message === 'object' && message !== null && 'id' in message && 'method' in message ? message.id : undefined;
    if (id === undefined) {
      view.postMessage(message, '*');
      return Promise.resolve(undefined);
    }
    return new Promise((resolve) => {
      const listen = (event: MessageEvent) => {
        if (event.source !== view || event.data?.id !== id || event.data?.method !== undefined) return;
        window.removeEventListener('message', listen);
        resolve(event.data);
      };
      window.addEventListener('message', listen);
      view.postMessage(message, '*');
    });
  }

  /**
   * Another frame on the same screen runs `script`, and this returns when it has. It is not the page's host, and it has
   * none of the page's policy: the page is `parent.frames[0]` for it.
   */
  stranger(script: string): Promise<void> {
    const other = document.createElement('iframe');
    other.setAttribute('sandbox', 'allow-scripts');
    const done = new Promise<void>((resolve) => {
      const listen = (event: MessageEvent) => {
        if (event.source !== other.contentWindow || event.data !== 'the stranger is done') return;
        window.removeEventListener('message', listen);
        resolve();
      };
      window.addEventListener('message', listen);
    });
    other.srcdoc = `<script>(async () => { ${script.replace(/</g, '\\u003c')}; parent.postMessage("the stranger is done", "*") })()</script>`;
    document.body.append(other);
    return done;
  }
}

declare global {
  interface Window {
    host: Host;
    /** The test gives this where the host passes calls on: the call as the server of the test answers it. */
    callServer: (name: string, args: Record<string, unknown>) => Promise<unknown>;
  }
}

window.host = new Host();
