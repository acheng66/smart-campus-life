import { defaultApi, readEvents } from "./client.mjs";

const api = (localStorage.getItem("campusApi") || defaultApi(window.location)).replace(/\/$/, "");
const token = () => localStorage.getItem("campusToken") || "";
const $ = selector => document.querySelector(selector);
const setText = (selector, value) => { $(selector).textContent = String(value ?? ""); };
const dialog = $("#login-dialog");
let conversationId = sessionStorage.getItem("campusConversation") || "";
let activeChat = null;
let sessionVersion = 0;

function clearSession() {
  sessionVersion += 1;
  activeChat?.abort();
  localStorage.removeItem("campusToken");
  sessionStorage.removeItem("campusConversation");
  conversationId = "";
  showAgentCards();
  setText("#agent-answer", "登录后可查询店铺、规则和优惠券。");
}

async function fetchApi(path, options = {}) {
  const sentToken = token();
  const response = await fetch(`${api}${path}`, {
    ...options,
    signal: options.signal || AbortSignal.timeout(15000),
    headers: {
      ...(options.body ? { "Content-Type": "application/json" } : {}),
      ...(sentToken ? { Authorization: sentToken } : {}),
      ...(options.headers || {}),
    },
  });
  if (response.status === 401 && token() === sentToken) {
    clearSession();
    setText("#auth-button", "登录");
  }
  return response;
}

async function request(path, options = {}) {
  const response = await fetchApi(path, options);
  const body = await response.json().catch(() => null);
  if (!response.ok || !body?.success) throw new Error(body?.errorMsg || "服务请求失败，请稍后重试");
  return body.data;
}

const errorMessage = error => ["TimeoutError", "AbortError"].includes(error.name)
  ? "请求已停止或超时，请重新查询结果。" : error.message;

function showShops(shops) {
  const container = $("#shops");
  container.replaceChildren();
  if (!shops.length) { setText("#shops", "没有找到匹配店铺。"); return; }
  shops.forEach(shop => {
    const item = document.createElement("article"); item.className = "shop";
    const copy = document.createElement("div");
    const title = document.createElement("h3"); title.textContent = shop.name;
    const detail = document.createElement("p");
    detail.textContent = `${shop.area || shop.address || "校园服务"}${shop.distance ? ` · 距离 ${Math.round(shop.distance)}m` : ""}`;
    const button = document.createElement("button"); button.type = "button"; button.textContent = "查看优惠券";
    button.onclick = () => askQuestion(`${shop.name}有什么优惠券？`);
    copy.append(title, detail, button); item.append(copy); container.append(item);
  });
}

function showAgentCards(cards = []) {
  const container = $("#agent-cards");
  container.replaceChildren();
  cards.forEach(card => {
    const item = document.createElement("article"); item.className = "agent-card";
    const title = document.createElement("strong"); title.textContent = card.title || "查询结果";
    const detail = document.createElement("span"); detail.textContent = card.description || "";
    item.append(title, detail);
    if (card.citation) {
      const citation = document.createElement("small");
      citation.textContent = `来源：${card.citation.sectionTitle || card.title || "商家资料"} · 文档 ${card.citation.documentId} / 版本 ${card.citation.documentVersion}${card.citation.page ? ` / 第 ${card.citation.page} 页` : ""}`;
      item.append(citation);
    }
    if (card.actionToken) {
      const button = document.createElement("button"); button.type = "button";
      button.textContent = card.actionLabel || "确认领取";
      const status = document.createElement("span"); status.setAttribute("role", "status");
      let orderId = null;
      let attempted = false;
      const version = sessionVersion;
      button.onclick = async () => {
        if (button.disabled || version !== sessionVersion) return;
        button.disabled = true;
        status.textContent = orderId ? "正在查询订单…" : "正在提交领取…";
        try {
          if (!attempted) {
            attempted = true;
            orderId = await request("/agent/actions/confirm", {
              method: "POST", body: JSON.stringify({ actionToken: card.actionToken }),
            });
          }
          if (!orderId) {
            const recovered = await request(`/voucher-order/for-voucher/${encodeURIComponent(card.voucherId)}`);
            if (!recovered) throw new Error("尚无已受理记录，请重新查询该券后领取。");
            orderId = recovered.orderId;
          }
          if (version !== sessionVersion) return;
          const result = await request(`/voucher-order/status/${encodeURIComponent(orderId)}`);
          if (version !== sessionVersion) return;
          if (result.state === "SUCCEEDED") {
            status.textContent = "领取成功，可在“我的优惠券”中查看。";
            button.textContent = "已领取";
          } else if (result.state === "FAILED") {
            status.textContent = result.error || "领取失败，请重新查询优惠券。";
            button.textContent = "领取失败";
          } else {
            status.textContent = "订单已受理，正在排队。请稍后刷新结果。";
            button.textContent = "刷新领取结果";
            button.disabled = false;
          }
        } catch (error) {
          if (version !== sessionVersion) return;
          status.textContent = `${errorMessage(error)} 可重查领取结果；尚无记录时请重新查询该券。`;
          button.textContent = "重查领取结果";
          button.disabled = false;
        }
      };
      item.append(button, status);
    }
    container.append(item);
  });
}

async function askQuestion(message) {
  if (activeChat) return;
  if (!token()) { dialog.showModal(); return; }
  message = message.trim();
  if (!message) return;
  const controller = new AbortController(); activeChat = controller;
  const version = sessionVersion;
  const timeout = setTimeout(() => controller.abort(), 90000);
  const submit = $("#agent-submit"); submit.disabled = true;
  $("#agent-cancel").hidden = false;
  $("#agent-form").setAttribute("aria-busy", "true");
  setText("#agent-answer", "正在查询校园服务…"); showAgentCards();
  let answer = "";
  let completed = false;
  try {
    const response = await fetchApi("/agent/chat/stream", {
      method: "POST", signal: controller.signal,
      body: JSON.stringify({ message, conversationId: conversationId || undefined }),
    });
    if (!response.ok) {
      const body = await response.json().catch(() => null);
      throw new Error(body?.errorMsg || "助手暂不可用");
    }
    await readEvents(response, event => {
      if (version !== sessionVersion) return;
      if (event.type === "error") throw new Error(event.message || "查询失败");
      if (event.conversationId) {
        conversationId = event.conversationId;
        sessionStorage.setItem("campusConversation", conversationId);
      }
      if (event.type === "status" && !answer) setText("#agent-answer", event.message);
      if (event.type === "delta") { answer += event.delta; setText("#agent-answer", answer); }
      if (event.type === "cards") showAgentCards(event.cards);
      if (event.type === "complete") completed = true;
    });
    if (!completed) throw new Error("连接已中断，请重新提问。");
  } catch (error) {
    if (version === sessionVersion) setText("#agent-answer", errorMessage(error));
  } finally {
    clearTimeout(timeout); activeChat = null;
    submit.disabled = false; $("#agent-cancel").hidden = true;
    $("#agent-form").setAttribute("aria-busy", "false");
  }
}

async function loadTypes() {
  try {
    const types = await request("/shop-type/list");
    const container = $("#types"); container.replaceChildren();
    types.forEach(type => {
      const button = document.createElement("button"); button.className = "type";
      button.type = "button"; button.textContent = type.name || "未命名";
      button.onclick = async () => {
        button.disabled = true;
        try { showShops(await request(`/shop/of/type?typeId=${type.id}&current=1`)); }
        catch (error) { setText("#shops", errorMessage(error)); }
        finally { button.disabled = false; }
      };
      container.append(button);
    });
  } catch (error) { setText("#types", errorMessage(error)); }
}

async function refreshSession() {
  if (!token()) { setText("#auth-button", "登录"); return; }
  try {
    const user = await request("/user/me");
    setText("#auth-button", `${user.nickName || "已登录"} · 退出`);
  } catch (error) {
    setText("#auth-button", token() ? "退出登录" : "登录");
    setText("#service-state", errorMessage(error));
  }
}

$("#shop-search").onsubmit = async event => {
  event.preventDefault();
  const button = event.currentTarget.querySelector("button"); button.disabled = true;
  try { showShops(await request(`/shop/of/name?name=${encodeURIComponent($("#shop-name").value.trim())}&current=1`)); }
  catch (error) { setText("#shops", errorMessage(error)); }
  finally { button.disabled = false; }
};
$("#agent-form").onsubmit = event => { event.preventDefault(); askQuestion($("#agent-message").value); };
$("#agent-cancel").onclick = () => activeChat?.abort();
$("#my-vouchers").onclick = () => askQuestion("我的优惠券");
$("#auth-button").onclick = async () => {
  if (!token()) { dialog.showModal(); return; }
  const button = $("#auth-button"); button.disabled = true;
  try { await request("/user/logout", { method: "POST" }); clearSession(); await refreshSession(); }
  catch (error) { setText("#service-state", `退出失败：${errorMessage(error)}`); }
  finally { button.disabled = false; }
};
$("#login-cancel").onclick = () => dialog.close();
$("#send-code").onclick = async () => {
  const button = $("#send-code"); button.disabled = true;
  try {
    await request(`/user/code?phone=${encodeURIComponent($("#phone-input").value.trim())}`, { method: "POST" });
    setText("#login-message", "验证码已发送。");
  } catch (error) { setText("#login-message", errorMessage(error)); }
  finally { button.disabled = false; }
};
$("#login-form").onsubmit = async event => {
  event.preventDefault();
  const button = $("#login-submit"); if (button.disabled) return; button.disabled = true;
  try {
    const receivedToken = await request("/user/login", { method: "POST", body: JSON.stringify({
      phone: $("#phone-input").value.trim(), code: $("#code-input").value.trim(),
    }) });
    clearSession(); localStorage.setItem("campusToken", receivedToken);
    dialog.close(); setText("#login-message", ""); await refreshSession();
    setText("#agent-answer", "已登录，现在可以问校园助手。");
  } catch (error) { setText("#login-message", errorMessage(error)); }
  finally { button.disabled = false; }
};
window.addEventListener("storage", event => {
  if (event.key === "campusToken") {
    sessionVersion += 1; activeChat?.abort(); conversationId = "";
    sessionStorage.removeItem("campusConversation"); showAgentCards();
    setText("#agent-answer", "登录状态已变化，请重新提问。"); refreshSession();
  }
});
(async () => {
  try { await request("/health"); setText("#service-state", "校园服务在线"); }
  catch (error) { setText("#service-state", errorMessage(error)); }
  await refreshSession(); await loadTypes();
})();
