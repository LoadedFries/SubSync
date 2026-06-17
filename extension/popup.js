const SRC_KEY = "subsync.srcLang";
const TGT_KEY = "subsync.tgtLang";
const OFFSET_KEY = "subsync.subtitleOffsetS";

// Google Translate language set, alphabetized by display name. Same list
// drives both selects. Backend strips region suffixes ("zh-CN" → "zh") and
// silently falls back to auto-detect if Whisper rejects the code.
const LANGUAGES = [
  ["af", "Afrikaans"],
  ["sq", "Albanian"],
  ["am", "Amharic"],
  ["ar", "Arabic"],
  ["hy", "Armenian"],
  ["az", "Azerbaijani"],
  ["eu", "Basque"],
  ["be", "Belarusian"],
  ["bn", "Bengali"],
  ["bs", "Bosnian"],
  ["bg", "Bulgarian"],
  ["ca", "Catalan"],
  ["ceb", "Cebuano"],
  ["zh-CN", "Chinese (Simplified)"],
  ["zh-TW", "Chinese (Traditional)"],
  ["co", "Corsican"],
  ["hr", "Croatian"],
  ["cs", "Czech"],
  ["da", "Danish"],
  ["nl", "Dutch"],
  ["en", "English"],
  ["eo", "Esperanto"],
  ["et", "Estonian"],
  ["fi", "Finnish"],
  ["fr", "French"],
  ["fy", "Frisian"],
  ["gl", "Galician"],
  ["ka", "Georgian"],
  ["de", "German"],
  ["el", "Greek"],
  ["gu", "Gujarati"],
  ["ht", "Haitian Creole"],
  ["ha", "Hausa"],
  ["haw", "Hawaiian"],
  ["he", "Hebrew"],
  ["hi", "Hindi"],
  ["hmn", "Hmong"],
  ["hu", "Hungarian"],
  ["is", "Icelandic"],
  ["ig", "Igbo"],
  ["id", "Indonesian"],
  ["ga", "Irish"],
  ["it", "Italian"],
  ["ja", "Japanese"],
  ["jv", "Javanese"],
  ["kn", "Kannada"],
  ["kk", "Kazakh"],
  ["km", "Khmer"],
  ["rw", "Kinyarwanda"],
  ["ko", "Korean"],
  ["ku", "Kurdish"],
  ["ky", "Kyrgyz"],
  ["lo", "Lao"],
  ["la", "Latin"],
  ["lv", "Latvian"],
  ["lt", "Lithuanian"],
  ["lb", "Luxembourgish"],
  ["mk", "Macedonian"],
  ["mg", "Malagasy"],
  ["ms", "Malay"],
  ["ml", "Malayalam"],
  ["mt", "Maltese"],
  ["mi", "Maori"],
  ["mr", "Marathi"],
  ["mn", "Mongolian"],
  ["my", "Myanmar (Burmese)"],
  ["ne", "Nepali"],
  ["no", "Norwegian"],
  ["ny", "Nyanja (Chichewa)"],
  ["or", "Odia (Oriya)"],
  ["ps", "Pashto"],
  ["fa", "Persian"],
  ["pl", "Polish"],
  ["pt", "Portuguese"],
  ["pa", "Punjabi"],
  ["ro", "Romanian"],
  ["ru", "Russian"],
  ["sm", "Samoan"],
  ["gd", "Scots Gaelic"],
  ["sr", "Serbian"],
  ["st", "Sesotho"],
  ["sn", "Shona"],
  ["sd", "Sindhi"],
  ["si", "Sinhala"],
  ["sk", "Slovak"],
  ["sl", "Slovenian"],
  ["so", "Somali"],
  ["es", "Spanish"],
  ["su", "Sundanese"],
  ["sw", "Swahili"],
  ["sv", "Swedish"],
  ["tl", "Tagalog (Filipino)"],
  ["tg", "Tajik"],
  ["ta", "Tamil"],
  ["tt", "Tatar"],
  ["te", "Telugu"],
  ["th", "Thai"],
  ["tr", "Turkish"],
  ["tk", "Turkmen"],
  ["uk", "Ukrainian"],
  ["ur", "Urdu"],
  ["ug", "Uyghur"],
  ["uz", "Uzbek"],
  ["vi", "Vietnamese"],
  ["cy", "Welsh"],
  ["xh", "Xhosa"],
  ["yi", "Yiddish"],
  ["yo", "Yoruba"],
  ["zu", "Zulu"],
];

function populate(selectId) {
  const sel = document.getElementById(selectId);
  if (!sel) return;
  const frag = document.createDocumentFragment();
  for (const [code, name] of LANGUAGES) {
    const opt = document.createElement("option");
    opt.value = code;
    opt.textContent = name;
    frag.appendChild(opt);
  }
  sel.appendChild(frag);
}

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

async function loadLangs() {
  const data = await chrome.storage.local.get([SRC_KEY, TGT_KEY, OFFSET_KEY]);
  document.getElementById("src").value = data[SRC_KEY] ?? "";
  document.getElementById("tgt").value = data[TGT_KEY] ?? "";
  const off = Number(data[OFFSET_KEY]);
  document.getElementById("offset").value = Number.isFinite(off) ? String(off) : "0";
}

function clampOffset(n) {
  if (!Number.isFinite(n)) return 0;
  if (n > 15) return 15;
  if (n < -15) return -15;
  // Round to 0.1 so display is clean even if user typed many decimals.
  return Math.round(n * 10) / 10;
}

async function saveOffset(value) {
  await chrome.storage.local.set({ [OFFSET_KEY]: value });
  flashSaved();
}

let savedFlashTimer = null;
function flashSaved() {
  const el = document.getElementById("save-status");
  if (!el) return;
  el.textContent = "Saved · ";
  el.classList.add("saved-flash");
  if (savedFlashTimer) clearTimeout(savedFlashTimer);
  savedFlashTimer = setTimeout(() => {
    el.textContent = "";
    el.classList.remove("saved-flash");
    savedFlashTimer = null;
  }, 1200);
}

function wireAutoSave() {
  for (const id of ["src", "tgt"]) {
    document.getElementById(id).addEventListener("change", async () => {
      await chrome.storage.local.set({
        [SRC_KEY]: document.getElementById("src").value,
        [TGT_KEY]: document.getElementById("tgt").value,
      });
      flashSaved();
    });
  }
  const offInput = document.getElementById("offset");
  // `input` fires on every spinner click / keystroke so the change reaches
  // the active session immediately — content.js listens on storage.onChanged.
  offInput.addEventListener("input", () => {
    const v = clampOffset(parseFloat(offInput.value));
    saveOffset(v);
  });
  // Re-clamp + repaint when the user blurs (handles raw "abc" → 0 fallback).
  offInput.addEventListener("change", () => {
    const v = clampOffset(parseFloat(offInput.value));
    offInput.value = String(v);
    saveOffset(v);
  });
  document.getElementById("offset-minus").addEventListener("click", () => {
    const v = clampOffset((parseFloat(offInput.value) || 0) - 0.5);
    offInput.value = String(v);
    saveOffset(v);
  });
  document.getElementById("offset-plus").addEventListener("click", () => {
    const v = clampOffset((parseFloat(offInput.value) || 0) + 0.5);
    offInput.value = String(v);
    saveOffset(v);
  });
}

document.addEventListener("DOMContentLoaded", () => {
  populate("src");
  populate("tgt");
  loadLangs();
  wireAutoSave();
});

refresh();
setInterval(refresh, 2000);
