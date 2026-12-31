import type { ByteChannel } from './transport';

/** Browser: a MessagePort. Buffers are transferred, not copied. */
export function portChannel(port: MessagePort): ByteChannel {
  return {
    open({ data, close }) {
      port.onmessage = (e) => (e.data === null ? close() : data(new Uint8Array(e.data)));
      port.start();
    },
    write(bytes) {
      const copy = bytes.slice(); // the caller keeps its own view for inspection
      port.postMessage(copy.buffer, [copy.buffer]);
    },
    close() {
      port.postMessage(null);
      port.close();
    },
  };
}
