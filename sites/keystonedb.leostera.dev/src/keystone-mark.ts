export interface KeystonePose {
  /** Vertical lift of the central terracotta keystone wedge in px (0 = locked). */
  readonly dropY: number;
  /** Horizontal spread of the two arch voussoirs in px (0 = seated). */
  readonly spreadX: number;
  /** Warm lock-in glow opacity (0..1). */
  readonly glow: number;
}

export const LOCKED: KeystonePose = { dropY: 0, spreadX: 0, glow: 0 };

export const ENTRANCE_MS = 920;
export const SPLIT_CYCLE_MS = 860;

function easeOutBack(t: number): number {
  const c1 = 1.45;
  const c3 = c1 + 1;
  return 1 + c3 * (t - 1) ** 3 + c1 * (t - 1) ** 2;
}

function easeOutCubic(t: number): number {
  return 1 - (1 - t) ** 3;
}

export function entrancePose(elapsedMs: number): KeystonePose {
  const t = Math.min(1, Math.max(0, elapsedMs / ENTRANCE_MS));
  if (t >= 1) return LOCKED;
  const archT = Math.min(1, t / 0.55);
  const spreadX = (1 - easeOutCubic(archT)) * 5.5;
  const wedgeT = Math.max(0, (t - 0.16) / 0.68);
  const clampedWedge = Math.min(1, wedgeT);
  const dropY = -(1 - easeOutBack(clampedWedge)) * 10;
  const glow = t > 0.68 ? Math.sin(((t - 0.68) / 0.32) * Math.PI) * 0.85 : 0;
  return { dropY, spreadX, glow };
}

export function splitPulsePose(elapsedMs: number): KeystonePose {
  const t = Math.min(1, Math.max(0, elapsedMs / SPLIT_CYCLE_MS));
  if (t >= 1) return LOCKED;
  if (t < 0.36) {
    const p = easeOutCubic(t / 0.36);
    return { dropY: -p * 7, spreadX: p * 5.5, glow: p * 0.45 };
  }
  const p = (t - 0.36) / 0.64;
  const settle = easeOutBack(p);
  return {
    dropY: -(1 - settle) * 7,
    spreadX: (1 - easeOutCubic(p)) * 5.5,
    glow: p > 0.55 ? Math.sin(((p - 0.55) / 0.45) * Math.PI) * 0.9 : 0.25,
  };
}

export function drawKeystone(
  ctx: CanvasRenderingContext2D,
  size: number,
  pose: KeystonePose,
): void {
  const scale = size / 76;
  ctx.clearRect(0, 0, size, size);
  ctx.save();
  ctx.scale(scale, scale);

  if (pose.glow > 0.01) {
    const rad = ctx.createRadialGradient(38, 28, 3, 38, 28, 30);
    rad.addColorStop(0, `rgba(227, 121, 73, ${(0.34 * pose.glow).toFixed(3)})`);
    rad.addColorStop(1, "rgba(227, 121, 73, 0)");
    ctx.fillStyle = rad;
    ctx.fillRect(0, 0, 76, 76);
  }

  const stoneGrad = ctx.createLinearGradient(38, 20, 38, 66);
  stoneGrad.addColorStop(0, "#3c3731");
  stoneGrad.addColorStop(1, "#221e1a");

  // Left arch stone
  ctx.save();
  ctx.translate(-pose.spreadX, 0);
  ctx.beginPath();
  ctx.moveTo(11, 66);
  ctx.lineTo(11, 41);
  ctx.bezierCurveTo(11, 29.5, 17.8, 20.2, 27.4, 16.2);
  ctx.lineTo(31.8, 33.8);
  ctx.bezierCurveTo(27.4, 35.7, 24.5, 39.7, 24.5, 45);
  ctx.lineTo(24.5, 66);
  ctx.closePath();
  ctx.fillStyle = stoneGrad;
  ctx.fill();
  ctx.lineWidth = 2;
  ctx.lineJoin = "round";
  ctx.strokeStyle = "#181512";
  ctx.stroke();
  ctx.restore();

  // Right arch stone
  ctx.save();
  ctx.translate(pose.spreadX, 0);
  ctx.beginPath();
  ctx.moveTo(65, 66);
  ctx.lineTo(65, 41);
  ctx.bezierCurveTo(65, 29.5, 58.2, 20.2, 48.6, 16.2);
  ctx.lineTo(44.2, 33.8);
  ctx.bezierCurveTo(48.6, 35.7, 51.5, 39.7, 51.5, 45);
  ctx.lineTo(51.5, 66);
  ctx.closePath();
  ctx.fillStyle = stoneGrad;
  ctx.fill();
  ctx.lineWidth = 2;
  ctx.lineJoin = "round";
  ctx.strokeStyle = "#181512";
  ctx.stroke();
  ctx.restore();

  // Central terracotta keystone wedge
  ctx.save();
  ctx.translate(0, pose.dropY);
  const wedgeGrad = ctx.createLinearGradient(38, 9, 38, 40);
  wedgeGrad.addColorStop(0, "#e37949");
  wedgeGrad.addColorStop(0.55, "#c2542d");
  wedgeGrad.addColorStop(1, "#963919");

  ctx.beginPath();
  ctx.moveTo(27.6, 11.5);
  ctx.quadraticCurveTo(38, 8.6, 48.4, 11.5);
  ctx.lineTo(43.2, 38.2);
  ctx.quadraticCurveTo(38, 36.8, 32.8, 38.2);
  ctx.closePath();
  ctx.fillStyle = wedgeGrad;
  ctx.fill();
  ctx.lineWidth = 2;
  ctx.lineJoin = "round";
  ctx.strokeStyle = "#6d260f";
  ctx.stroke();

  // Top bevel sheen
  ctx.beginPath();
  ctx.moveTo(31.2, 15.2);
  ctx.quadraticCurveTo(38, 13.4, 44.8, 15.2);
  ctx.strokeStyle = "rgba(247, 191, 162, 0.72)";
  ctx.lineWidth = 2;
  ctx.lineCap = "round";
  ctx.stroke();
  ctx.restore();

  ctx.restore();
}

export function animateKeystoneMark(
  canvas: HTMLCanvasElement,
  ctx: CanvasRenderingContext2D,
): () => void {
  const reduced =
    typeof window !== "undefined" &&
    window.matchMedia?.("(prefers-reduced-motion: reduce)").matches;
  const dpr = typeof window !== "undefined" ? Math.min(window.devicePixelRatio || 1, 2) : 1;
  const cssSize = 74;
  canvas.width = Math.round(cssSize * dpr);
  canvas.height = Math.round(cssSize * dpr);

  const render = (pose: KeystonePose) => {
    ctx.save();
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    drawKeystone(ctx, cssSize, pose);
    ctx.restore();
  };

  if (reduced) {
    render(LOCKED);
    return () => {};
  }

  let rafId = 0;
  let mode: "entrance" | "pulse" | "idle" = "entrance";
  let startTime = performance.now();

  const frame = (now: number) => {
    const elapsed = now - startTime;
    if (mode === "entrance") {
      render(entrancePose(elapsed));
      if (elapsed >= ENTRANCE_MS) {
        mode = "idle";
        render(LOCKED);
        return;
      }
      rafId = requestAnimationFrame(frame);
    } else if (mode === "pulse") {
      render(splitPulsePose(elapsed));
      if (elapsed >= SPLIT_CYCLE_MS) {
        mode = "idle";
        render(LOCKED);
        return;
      }
      rafId = requestAnimationFrame(frame);
    }
  };

  rafId = requestAnimationFrame(frame);

  const onClick = () => {
    cancelAnimationFrame(rafId);
    mode = "pulse";
    startTime = performance.now();
    rafId = requestAnimationFrame(frame);
  };
  canvas.addEventListener("click", onClick);

  return () => {
    cancelAnimationFrame(rafId);
    canvas.removeEventListener("click", onClick);
  };
}
