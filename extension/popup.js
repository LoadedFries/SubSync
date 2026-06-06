async function refresh() {
  const backendEl = document.getElementById("backend");
  const sessEl = document.getElementById("sessions");
  try {
    const r = await fetch("http://127.0.0.1:8765/health");
    const j = await r.json();
    backendEl.textContent = "online";
    backendEl.className = "ok";
    sessEl.textContent = String(j.sessions ?? 0);
  } catch {
    backendEl.textContent = "offline";
    backendEl.className = "bad";
    sessEl.textContent = "—";
  }
}
refresh();
setInterval(refresh, 2000);
