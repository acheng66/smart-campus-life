const api = localStorage.getItem("campusApi") || "http://127.0.0.1:8082";
const token = () => localStorage.getItem("campusToken") || "";

const request = async (path, options = {}) => {
  const response = await fetch(`${api}${path}`, {
    ...options,
    headers: {
      ...(options.body ? { "Content-Type": "application/json" } : {}),
      ...(token() ? { Authorization: token() } : {}),
      ...(options.headers || {}),
    },
  });
  const body = await response.json().catch(() => null);
  if (!response.ok || !body?.success) throw new Error(body?.errorMsg || "服务请求失败");
  return body.data;
};

const text = (value) => String(value ?? "");
const setText = (selector, value) => { document.querySelector(selector).textContent = value; };

const showShops = (shops) => {
  const container = document.querySelector("#shops");
  container.replaceChildren();
  if (!shops.length) { container.innerHTML = '<p class="empty">没有找到匹配店铺。</p>'; return; }
  shops.forEach((shop) => {
    const item = document.createElement("article"); item.className = "shop";
    const copy = document.createElement("div");
    const title = document.createElement("h3"); title.textContent = text(shop.name);
    const detail = document.createElement("p"); detail.textContent = `${text(shop.area || shop.address || "校园服务")}${shop.distance ? ` · 距离 ${Math.round(shop.distance)}m` : ""}`;
    const score = document.createElement("span"); score.className = "score"; score.textContent = shop.score ? (shop.score / 10).toFixed(1) : "—";
    copy.append(title, detail); item.append(copy, score); container.append(item);
  });
};

const showAgentCards = (cards = []) => {
  const container = document.querySelector("#agent-cards");
  container.replaceChildren();
  cards.forEach((card) => {
    const item = document.createElement("article"); item.className = "agent-card";
    const title = document.createElement("strong"); title.textContent = text(card.title);
    const detail = document.createElement("span"); detail.textContent = text(card.description);
    item.append(title, detail); container.append(item);
  });
};

async function loadTypes() {
  try {
    const types = await request("/shop-type/list");
    const container = document.querySelector("#types"); container.replaceChildren();
    types.forEach((type) => {
      const button = document.createElement("button"); button.className = "type"; button.type = "button"; button.textContent = text(type.name || "未命名");
      button.onclick = async () => { try { showShops(await request(`/shop/of/type?typeId=${type.id}&current=1`)); } catch (error) { setText("#shops", error.message); } };
      container.append(button);
    });
  } catch (error) { setText("#types", error.message); }
}

async function refreshSession() {
  const button = document.querySelector("#auth-button");
  if (!token()) { button.textContent = "登录"; return; }
  try { const user = await request("/user/me"); button.textContent = `${text(user.nickName || "已登录")} · 退出`; }
  catch (_) { localStorage.removeItem("campusToken"); button.textContent = "登录"; }
}

document.querySelector("#shop-search").onsubmit = async (event) => {
  event.preventDefault();
  try { const name = document.querySelector("#shop-name").value.trim(); showShops(await request(`/shop/of/name?name=${encodeURIComponent(name)}&current=1`)); }
  catch (error) { setText("#shops", error.message); }
};

document.querySelector("#agent-form").onsubmit = async (event) => {
  event.preventDefault();
  if (!token()) { setText("#agent-answer", "请先登录，再使用校园助手。"); document.querySelector("#login-dialog").showModal(); return; }
  setText("#agent-answer", "正在查询校园服务…"); showAgentCards();
  try {
    const data = await request("/agent/chat", { method: "POST", body: JSON.stringify({ message: document.querySelector("#agent-message").value }) });
    setText("#agent-answer", data.answer); showAgentCards(data.cards);
  } catch (error) { setText("#agent-answer", error.message); }
};

const dialog = document.querySelector("#login-dialog");
const loginMessage = (message) => setText("#login-message", message);
document.querySelector("#auth-button").onclick = async () => {
  if (token()) {
    try { await request("/user/logout", { method: "POST" }); } catch (_) { /* local logout remains safe */ }
    localStorage.removeItem("campusToken"); await refreshSession(); return;
  }
  dialog.showModal();
};

document.querySelector("#send-code").onclick = async () => {
  const phone = document.querySelector("#phone-input").value.trim();
  try { await request(`/user/code?phone=${encodeURIComponent(phone)}`, { method: "POST" }); loginMessage("验证码已发送。开发环境请在 API 容器日志中查看。"); }
  catch (error) { loginMessage(error.message); }
};

document.querySelector("#login-form").onsubmit = async (event) => {
  event.preventDefault();
  const phone = document.querySelector("#phone-input").value.trim(); const code = document.querySelector("#code-input").value.trim();
  try {
    const receivedToken = await request("/user/login", { method: "POST", body: JSON.stringify({ phone, code }) });
    localStorage.setItem("campusToken", receivedToken); dialog.close(); loginMessage(""); await refreshSession(); setText("#agent-answer", "已登录，现在可以问校园助手。");
  } catch (error) { loginMessage(error.message); }
};

(async () => {
  try { await request("/health"); setText("#service-state", "校园服务在线"); }
  catch (_) { setText("#service-state", "服务未连接"); }
  await refreshSession(); loadTypes();
})();
