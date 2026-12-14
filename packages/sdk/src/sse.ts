/**
 * Chunk-boundary-safe Server-Sent Events (SSE) parser built on Web ReadableStream
 * and TextDecoder with zero external dependencies.
 */

export interface SseEvent {
  event: string;
  data: string;
  id?: string;
}

/**
 * Parse a ReadableStream<Uint8Array> of `text/event-stream` bytes into discrete SSE events.
 * Handles arbitrary TCP/chunk splits, multi-byte UTF-8 boundaries, CRLF/LF line endings,
 * multi-line `data:` blocks, and comment lines (`:...`).
 */
export async function* parseSseStream(
  stream: ReadableStream<Uint8Array>,
): AsyncGenerator<SseEvent, void, void> {
  const reader = stream.getReader();
  const decoder = new TextDecoder("utf-8");

  let buffer = "";
  let eventName = "message";
  let eventId: string | undefined;
  let dataLines: string[] = [];

  const flushEvent = (): SseEvent | null => {
    if (dataLines.length === 0) {
      eventName = "message";
      eventId = undefined;
      return null;
    }
    const ev: SseEvent = {
      event: eventName,
      data: dataLines.join("\n"),
      ...(eventId !== undefined ? { id: eventId } : {}),
    };
    eventName = "message";
    eventId = undefined;
    dataLines = [];
    return ev;
  };

  const processLine = (rawLine: string): SseEvent | null => {
    const line = rawLine.endsWith("\r") ? rawLine.slice(0, -1) : rawLine;
    if (line === "") {
      return flushEvent();
    }
    if (line.startsWith(":")) {
      // SSE comment / keep-alive heartbeat
      return null;
    }
    const colonIdx = line.indexOf(":");
    const field = colonIdx === -1 ? line : line.slice(0, colonIdx);
    let value = colonIdx === -1 ? "" : line.slice(colonIdx + 1);
    if (value.startsWith(" ")) {
      value = value.slice(1);
    }

    switch (field) {
      case "data":
        dataLines.push(value);
        break;
      case "event":
        eventName = value || "message";
        break;
      case "id":
        if (!value.includes("\0")) {
          eventId = value;
        }
        break;
      default:
        break;
    }
    return null;
  };

  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) {
        break;
      }
      if (value) {
        buffer += decoder.decode(value, { stream: true });
        let nlIdx = buffer.indexOf("\n");
        while (nlIdx !== -1) {
          const rawLine = buffer.slice(0, nlIdx);
          buffer = buffer.slice(nlIdx + 1);
          const emitted = processLine(rawLine);
          if (emitted !== null) {
            yield emitted;
          }
          nlIdx = buffer.indexOf("\n");
        }
      }
    }

    // Flush remaining UTF-8 decoder state and trailing partial line without newline
    buffer += decoder.decode();
    if (buffer.length > 0) {
      const lines = buffer.split("\n");
      for (const rawLine of lines) {
        const emitted = processLine(rawLine);
        if (emitted !== null) {
          yield emitted;
        }
      }
    }

    const finalEvent = flushEvent();
    if (finalEvent !== null) {
      yield finalEvent;
    }
  } finally {
    reader.releaseLock();
  }
}
