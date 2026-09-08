export function defaultApi(location) {
  const local = ["127.0.0.1", "localhost", "[::1]"].includes(location.hostname);
  return local && location.port === "5173" ? `${location.protocol}//${location.hostname}:8082` : "/api";
}

// Network chunks can split UTF-8 characters and SSE frame boundaries anywhere.
export async function readEvents(response, onEvent) {
  if (!response.body) throw new Error("浏览器无法读取流式回答");
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let pending = "";
  try {
    while (true) {
      const { value, done } = await reader.read();
      pending += decoder.decode(value, { stream: !done });
      let boundary;
      while ((boundary = /\r?\n\r?\n/.exec(pending))) {
        const frame = pending.slice(0, boundary.index);
        pending = pending.slice(boundary.index + boundary[0].length);
        const data = frame.split(/\r?\n/).filter(line => line.startsWith("data:"))
          .map(line => line.slice(5).replace(/^ /, "")).join("\n");
        if (data) onEvent(JSON.parse(data));
      }
      if (done) break;
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}
