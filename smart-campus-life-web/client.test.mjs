import test from "node:test";
import assert from "node:assert/strict";
import { defaultApi, readEvents } from "./client.mjs";

test("production uses same origin while local 5173 uses the development API", () => {
  assert.equal(defaultApi({ hostname: "campus.example", port: "", protocol: "https:" }), "/api");
  assert.equal(defaultApi({ hostname: "localhost", port: "5173", protocol: "http:" }), "http://localhost:8082");
  assert.equal(defaultApi({ hostname: "127.0.0.1", port: "80", protocol: "http:" }), "/api");
});

test("SSE parses Chinese text split at every byte and ignores keepalives", async () => {
  const bytes = new TextEncoder().encode(': keep-alive\r\n\r\ndata: {"type":"delta","delta":"校园"}\r\n\r\ndata: {"type":"complete"}\n\n');
  const response = new Response(new ReadableStream({
    start(controller) {
      for (const byte of bytes) controller.enqueue(new Uint8Array([byte]));
      controller.close();
    },
  }));
  const events = [];
  await readEvents(response, event => events.push(event));
  assert.deepEqual(events, [{ type: "delta", delta: "校园" }, { type: "complete" }]);
});

test("malformed SSE terminates and cancels the reader", async () => {
  let cancelled = false;
  const response = new Response(new ReadableStream({
    start(controller) { controller.enqueue(new TextEncoder().encode("data: not-json\n\n")); },
    cancel() { cancelled = true; },
  }));
  await assert.rejects(readEvents(response, () => {}), SyntaxError);
  assert.equal(cancelled, true);
});

import { readFile } from "node:fs/promises";
import vm from "node:vm";

async function application(fetchOverride = () => null) {
  const html = await readFile(new URL("./index.html", import.meta.url), "utf8");
  const source = await readFile(new URL("./app.js", import.meta.url), "utf8");
  class Element {
    constructor(tag = "div") { this.tag = tag; this.children = []; this.value = ""; this.disabled = false; }
    append(...items) { this.children.push(...items); }
    replaceChildren(...items) { this.children = items; }
    setAttribute() {}
    showModal() { this.open = true; }
    close() { this.open = false; }
  }
  const elements = new Map([...html.matchAll(/id="([^"]+)"/g)].map(match => [`#${match[1]}`, new Element()]));
  const storage = new Map([["campusToken", "test-session"]]);
  const session = new Map();
  const asStorage = map => ({ getItem: key => map.get(key) ?? null, setItem: (key, value) => map.set(key, value), removeItem: key => map.delete(key) });
  const calls = [];
  const card = { type: "voucher", title: "测试优惠券", voucherId: 3, actionToken: "test-action" };
  const envelope = data => new Response(JSON.stringify({ success: true, data }));
  const context = vm.createContext({
    document: { querySelector: selector => {
      assert.ok(elements.has(selector), `Missing HTML element ${selector}`);
      return elements.get(selector);
    }, createElement: tag => new Element(tag) },
    window: { location: { hostname: "campus.example", port: "", protocol: "https:" }, addEventListener() {} },
    localStorage: asStorage(storage), sessionStorage: asStorage(session),
    defaultApi, readEvents, AbortSignal, AbortController, setTimeout, clearTimeout,
    fetch: async (url, options) => {
      calls.push({ url, options });
      const override = await fetchOverride(url, options);
      if (override) return override;
      if (url === "/api/user/me") return envelope({ nickName: "测试用户" });
      if (url === "/api/shop-type/list") return envelope([]);
      if (url === "/api/agent/chat/stream") {
        const events = [
          { type: "metadata", conversationId: "conversation-12345678" },
          { type: "delta", delta: "请确认领取。" },
          { type: "cards", cards: [card] }, { type: "complete" },
        ];
        return new Response(events.map(event => `data: ${JSON.stringify(event)}\n\n`).join(""));
      }
      return envelope({});
    },
  });
  await vm.runInContext(source.replace(/^import[^\n]+\n/, ""), context);
  return { context, elements, calls };
}

test("application preserves conversation across questions and releases submit controls", async () => {
  const app = await application();
  await vm.runInContext('askQuestion("有什么券？")', app.context);
  await vm.runInContext('askQuestion("这张券呢？")', app.context);
  const chats = app.calls.filter(call => call.url.endsWith("/chat/stream"));
  assert.equal(JSON.parse(chats[1].options.body).conversationId, "conversation-12345678");
  assert.equal(app.elements.get("#agent-answer").textContent, "请确认领取。");
  assert.equal(app.elements.get("#agent-submit").disabled, false);
  assert.equal(app.elements.get("#agent-cancel").hidden, true);
});

test("lost acceptance response recovers by voucher without submitting the token again", async () => {
  const orderId = "4611686018427387905";
  const app = await application(url => {
    if (url.endsWith("/actions/confirm")) throw new Error("connection lost");
    if (url.includes("/for-voucher/") || url.includes("/status/")) {
      return new Response(JSON.stringify({ success: true, data: { orderId, state: "SUCCEEDED" } }));
    }
    return null;
  });
  await vm.runInContext('askQuestion("有什么券？")', app.context);
  const card = app.elements.get("#agent-cards").children[0];
  const button = card.children.find(child => child.tag === "button");
  await button.onclick();
  assert.equal(button.textContent, "重查领取结果");
  await button.onclick();
  assert.equal(button.textContent, "已领取");
  assert.equal(app.calls.filter(call => call.url.endsWith("/actions/confirm")).length, 1);
  assert.ok(app.calls.some(call => call.url.endsWith(`/status/${orderId}`)));
});

test("login cancel closes the dialog without submitting login", async () => {
  const app = await application();
  const dialog = app.elements.get("#login-dialog"); dialog.showModal();
  app.elements.get("#login-cancel").onclick();
  assert.equal(dialog.open, false);
  assert.ok(!app.calls.some(call => call.url.endsWith("/user/login")));
});
