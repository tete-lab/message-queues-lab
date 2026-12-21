(() => {
const root = document.getElementById("mq-learning");
const byId = id => root.querySelector("#" + id);
function element(tag,text){
  const node=document.createElement(tag);
  node.textContent=text;
  return node;
}
const liveButtons = [...root.querySelectorAll("[data-live]")];
const liveStatus = byId("live-status");
const ownEvents = new Set();
const rendered = new Set();
let cursor = 0;
let polling = false;

async function api(path, options) {
  const response = await fetch(new URL(path, location.href), { ...options, cache:"no-store", signal:AbortSignal.timeout(25000) });
  if (!response.ok) throw new Error("HTTP " + response.status);
  return response.json();
}
function log(text) {
  const list = byId("events");
  list.append(element("li", text));
  if (list.childElementCount > 70) list.firstElementChild.remove();
  list.scrollTop = list.scrollHeight;
}
function logEvents(entries) {
  for (const entry of entries) {
    cursor = Math.max(cursor, entry.sequence);
    if (!ownEvents.has(entry.eventId) || rendered.has(entry.sequence)) continue;
    rendered.add(entry.sequence);
    log(entry.broker + " · " + entry.stage + " · " + entry.eventId.slice(0,8) + " · " + entry.details);
  }
}
async function poll() {
  if (polling || ownEvents.size === 0 || document.hidden) return;
  polling = true;
  try {
    logEvents(await api("api/events?after=" + cursor));
  } catch (error) {
    liveStatus.textContent = "실행 기록 연결이 끊겼습니다. " + error.message;
  } finally {
    polling = false;
  }
}
async function runLive(action) {
  const orderId = byId("order").value.trim();
  if (action !== "replay" && !/^[A-Za-z0-9_-]{1,40}$/.test(orderId)) {
    liveStatus.textContent = "주문 ID에 영문, 숫자, 하이픈 또는 밑줄을 1–40자 입력하세요.";
    byId("order").focus();
    return;
  }
  liveButtons.forEach(button => button.disabled = true);
  liveStatus.textContent = "브로커 응답을 기다리는 중입니다.";
  try {
    if (action === "replay") {
      const records = await api("api/kafka/replay");
      for (const record of records) {
        log("Kafka · replay · P" + record.partition + " · offset " + record.offset + " · key " + record.orderId + " · " + record.eventId.slice(0,8));
      }
      liveStatus.textContent = records.length + "건을 보존 구간에서 다시 읽었습니다. 최대 100건까지 표시합니다.";
    } else {
      const broker = action === "dead" ? "rabbit" : action;
      const result = await api("api/orders/" + broker, {
        method:"POST", headers:{"Content-Type":"application/json"},
        body:JSON.stringify({orderId,fail:action === "dead"})
      });
      ownEvents.add(result.eventId);
      logEvents(await api("api/events"));
      liveStatus.textContent = "발행이 확인됐습니다. 아래에서 워커 또는 컨슈머의 처리를 확인하세요.";
    }
  } catch (error) {
    liveStatus.textContent = "브로커 요청 결과를 확인할 수 없습니다. " + error.message;
  } finally {
    liveButtons.forEach(button => button.disabled = false);
  }
}
async function connect() {
  liveButtons.forEach(button => button.disabled = true);
  liveStatus.textContent = "실습 서버에서 이 페이지를 열면 실제 브로커로 전송할 수 있습니다.";
  if (location.protocol === "file:") return;
  try {
    const entries = await api("api/events");
    if (!Array.isArray(entries)) return;
    liveStatus.textContent = "Spring Boot 실습 서버에 연결됐습니다.";
    liveButtons.forEach(button => button.disabled = false);
    liveButtons.forEach(button => button.addEventListener("click", () => runLive(button.dataset.live)));
    setInterval(poll, 1000);
  } catch {
    liveStatus.textContent = "Spring Boot 실습 서버에서 이 페이지를 열면 실제 브로커로 전송할 수 있습니다.";
  }
}
connect();
})();
