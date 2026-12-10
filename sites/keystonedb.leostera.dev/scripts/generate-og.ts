import { spawnSync } from "node:child_process";
import { readFileSync, unlinkSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";

const siteDir = resolve(import.meta.dirname, "..");
const fontPath = resolve(
  siteDir,
  "node_modules/@fontsource/bricolage-grotesque/files/bricolage-grotesque-latin-800-normal.woff2",
);
const fontB64 = readFileSync(fontPath).toString("base64");
const svgMarkup = readFileSync(resolve(siteDir, "public/keystonedb.svg"), "utf8");
const outPath = resolve(siteDir, "public/og.png");
const htmlPath = resolve(siteDir, ".og-render.tmp.html");

const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<style>
  @font-face {
    font-family: "Bricolage Grotesque";
    font-style: normal;
    font-weight: 800;
    src: url("data:font/woff2;base64,${fontB64}") format("woff2");
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  html, body {
    width: 1200px;
    height: 630px;
    overflow: hidden;
    background: #f8f6f0;
    color: #23201c;
    font-family: -apple-system, BlinkMacSystemFont, "SF Pro Text", "Segoe UI", system-ui, sans-serif;
    -webkit-font-smoothing: antialiased;
  }
  .canvas {
    position: relative;
    width: 1200px;
    height: 630px;
    padding: 48px 54px 44px;
    display: grid;
    grid-template-columns: 1.12fr 0.96fr;
    gap: 40px;
    align-items: center;
    background:
      radial-gradient(640px 420px at 14% 20%, rgba(217, 104, 56, 0.16), transparent 68%),
      radial-gradient(520px 380px at 88% 85%, rgba(194, 84, 45, 0.09), transparent 70%),
      #f8f6f0;
  }
  .frame {
    position: absolute;
    inset: 16px;
    border: 1.5px solid #e4ddd0;
    border-radius: 22px;
    pointer-events: none;
  }
  .left {
    display: flex;
    flex-direction: column;
    gap: 22px;
    position: relative;
    z-index: 1;
  }
  .brand-row {
    display: flex;
    align-items: center;
    gap: 18px;
  }
  .mark {
    width: 82px;
    height: 82px;
    flex: none;
    filter: drop-shadow(0 6px 14px rgba(150, 57, 25, 0.22));
  }
  .mark svg { width: 82px; height: 82px; display: block; }
  .wordmark {
    font-family: "Bricolage Grotesque", system-ui, sans-serif;
    font-size: 62px;
    font-weight: 800;
    line-height: 1;
    letter-spacing: -0.04em;
    background: linear-gradient(110deg, #23201c 0%, #23201c 62%, #c2542d 100%);
    -webkit-background-clip: text;
    background-clip: text;
    color: transparent;
  }
  .subtitle {
    font-size: 25px;
    line-height: 1.32;
    font-weight: 500;
    color: #4f4840;
    letter-spacing: -0.015em;
    max-width: 540px;
  }
  .stats-row {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 12px;
  }
  .stat {
    background: #fffefb;
    border: 1.5px solid #e4ddd0;
    border-radius: 14px;
    padding: 13px 14px;
  }
  .stat-num {
    font-family: "Bricolage Grotesque", system-ui, sans-serif;
    font-size: 30px;
    font-weight: 800;
    line-height: 1.05;
    color: #b44620;
    letter-spacing: -0.03em;
  }
  .stat-label {
    margin-top: 4px;
    font-size: 13px;
    font-weight: 600;
    color: #675e54;
  }
  .install-pill {
    display: inline-flex;
    align-items: center;
    gap: 10px;
    align-self: flex-start;
    padding: 12px 20px;
    border-radius: 12px;
    background: #23201c;
    color: #f8f6f0;
    font-family: "SFMono-Regular", ui-monospace, Consolas, monospace;
    font-size: 18px;
    font-weight: 600;
  }
  .install-prompt { color: #e37949; }

  .right {
    display: flex;
    flex-direction: column;
    gap: 16px;
  }
  .code-card {
    background: #1f1c18;
    color: #f4efe6;
    border-radius: 18px;
    padding: 22px 24px;
    box-shadow: 0 18px 40px rgba(35, 32, 28, 0.16);
    font-family: "SFMono-Regular", ui-monospace, Consolas, monospace;
    font-size: 15px;
    line-height: 1.65;
  }
  .c-muted { color: #9c9183; }
  .c-kw { color: #e37949; font-weight: 600; }
  .c-str { color: #c7d99b; }
  .c-fn { color: #f6d2a2; }

  .split-card {
    background: #fffefb;
    border: 1.5px solid #e4ddd0;
    border-radius: 18px;
    padding: 18px 22px;
    box-shadow: 0 10px 26px rgba(35, 32, 28, 0.06);
  }
  .split-head {
    display: flex;
    justify-content: space-between;
    align-items: baseline;
    margin-bottom: 12px;
  }
  .split-title {
    font-family: "Bricolage Grotesque", system-ui, sans-serif;
    font-size: 17px;
    font-weight: 800;
    color: #23201c;
  }
  .split-tag {
    font-size: 12.5px;
    font-weight: 700;
    color: #9e3d1a;
    background: #f9e4d8;
    padding: 2px 9px;
    border-radius: 999px;
  }
  .chain {
    display: flex;
    align-items: center;
    gap: 8px;
  }
  .shard {
    flex: 1;
    background: #faf7f2;
    border: 1.5px solid #e4ddd0;
    border-radius: 11px;
    padding: 10px 12px;
    font-family: "SFMono-Regular", ui-monospace, Consolas, monospace;
  }
  .shard-hi {
    border-color: #c2542d;
    background: #fdf3ed;
  }
  .shard-id { font-size: 13px; font-weight: 700; color: #23201c; }
  .shard-rng { font-size: 12px; color: #6b6156; margin-top: 2px; }
  .arrow { font-size: 18px; font-weight: 700; color: #c2542d; }
  .card-foot {
    margin-top: 12px;
    padding-top: 10px;
    border-top: 1px solid #efeae0;
    display: flex;
    justify-content: space-between;
    font-size: 12.5px;
    font-weight: 600;
    color: #675e54;
  }
</style>
</head>
<body>
  <div class="canvas">
    <div class="frame"></div>
    <div class="left">
      <div class="brand-row">
        <div class="mark">${svgMarkup}</div>
        <div class="wordmark">KeystoneDB</div>
      </div>
      <div class="subtitle">
        The edge database built on Cloudflare Durable Objects.
      </div>
      <div class="stats-row">
        <div class="stat">
          <div class="stat-num">Instant</div>
          <div class="stat-label">DB on first call</div>
        </div>
        <div class="stat">
          <div class="stat-num">1 → ∞</div>
          <div class="stat-label">live auto-sharding</div>
        </div>
        <div class="stat">
          <div class="stat-num">$0 idle</div>
          <div class="stat-label">storage only</div>
        </div>
      </div>
      <div class="install-pill">
        <span class="install-prompt">$</span>
        <span>bun add keystonedb</span>
      </div>
    </div>

    <div class="right">
      <div class="code-card">
        <div class="c-muted">// Isolated DB per user, tenant, or agent</div>
        <div><span class="c-kw">using</span> db = env.KEYSTONE.<span class="c-fn">open</span>(<span class="c-str">"acme"</span>, {</div>
        <div>&nbsp;&nbsp;jurisdiction: <span class="c-str">"eu"</span>,</div>
        <div>});</div>
        <div style="height:8px"></div>
        <div><span class="c-kw">await</span> db.<span class="c-fn">put</span>([<span class="c-str">"user"</span>, <span class="c-str">"alice"</span>], {</div>
        <div>&nbsp;&nbsp;role: <span class="c-str">"admin"</span>,</div>
        <div>}, { ifAbsent: <span class="c-kw">true</span> });</div>
        <div style="height:8px"></div>
        <div><span class="c-kw">const</span> page = <span class="c-kw">await</span> db.<span class="c-fn">scan</span>({</div>
        <div>&nbsp;&nbsp;prefix: [<span class="c-str">"user"</span>], direction: <span class="c-str">"desc"</span>,</div>
        <div>});</div>
      </div>

      <div class="split-card">
        <div class="split-head">
          <div class="split-title">Splits live across Durable Objects</div>
          <div class="split-tag">0 lost writes</div>
        </div>
        <div class="chain">
          <div class="shard">
            <div class="shard-id">shard-0</div>
            <div class="shard-rng">[−∞, "m")</div>
          </div>
          <div class="arrow">→</div>
          <div class="shard shard-hi">
            <div class="shard-id">shard-1</div>
            <div class="shard-rng">["m", "t")</div>
          </div>
          <div class="arrow">→</div>
          <div class="shard shard-hi">
            <div class="shard-id">shard-2</div>
            <div class="shard-rng">["t", +∞)</div>
          </div>
        </div>
        <div class="card-foot">
          <span>keystonedb.leostera.dev</span>
          <span>Up to 76k RPS · 6.3 ms p50</span>
        </div>
      </div>
    </div>
  </div>
</body>
</html>`;

writeFileSync(htmlPath, html, "utf8");
try {
  const chrome = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
  const res = spawnSync(
    chrome,
    [
      "--headless=new",
      "--disable-gpu",
      "--hide-scrollbars",
      "--window-size=1200,630",
      "--force-device-scale-factor=2",
      `--screenshot=${outPath}`,
      `file://${htmlPath}`,
    ],
    { encoding: "utf8" },
  );
  if (res.status !== 0) {
    throw new Error(`Chrome failed (${res.status}): ${res.stderr}`);
  }
  console.log(`Generated ${outPath}`);
} finally {
  unlinkSync(htmlPath);
}
